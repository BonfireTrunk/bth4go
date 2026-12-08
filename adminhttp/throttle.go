package adminhttp

import (
	"cmp"
	"maps"
	"slices"
	"sync"

	"github.com/BonfireTrunk/bth4go"
)

const (
	throttleMaxFailures          = 5
	throttleBlockMillis          = 10_000
	throttleMaxBlockMillis       = 900_000
	throttleMaxBlocks            = 7
	throttleForgetMillis         = 900_000
	throttleResetMillis          = 900_000
	defaultLoginThrottleCapacity = 10_000
)

type throttleEntry struct {
	attempts        int
	blockedUntil    int64
	lastAttempt     int64
	blocks          int
	touched         int64
	previousTouched int64
	refusalReported bool
}

// loginThrottle blocks keys after repeated failed login attempts with exponential backoff from
// 10 seconds up to 15 minutes. Keys named in kept (known user keys) are never evicted by floods.
type loginThrottle struct {
	mu           sync.Mutex
	entries      map[string]throttleEntry
	clock        bth.Clock
	kept         map[string]struct{}
	capacity     int
	noRoomBefore int64
}

func newLoginThrottle(clock bth.Clock, kept map[string]struct{}, capacity int) *loginThrottle {
	keptCopy := make(map[string]struct{}, len(kept))
	maps.Copy(keptCopy, kept)
	return &loginThrottle{
		entries:  make(map[string]throttleEntry),
		clock:    clock,
		kept:     keptCopy,
		capacity: capacity,
	}
}

// attempt checks and records one login attempt atomically before password verification.
// It returns milliseconds the key must wait, or 0 when the attempt may proceed.
func (t *loginThrottle) attempt(key string) int64 {
	now := t.clock.Now().UnixMilli()
	t.mu.Lock()
	defer t.mu.Unlock()

	if old, ok := t.entries[key]; ok {
		next, wait := countAttempt(&old, now)
		t.entries[key] = next
		return wait
	}
	if _, isKept := t.kept[key]; !isKept && len(t.entries) >= t.capacity && !t.makeRoomLocked(now) {
		return 0
	}
	next, wait := countAttempt(nil, now)
	t.entries[key] = next
	return wait
}

func countAttempt(old *throttleEntry, now int64) (throttleEntry, int64) {
	if old != nil && old.blockedUntil > now {
		return *old, old.blockedUntil - now
	}
	blocks := 0
	if old != nil && now-old.touched <= throttleResetMillis {
		blocks = old.blocks
	}
	remembered := old != nil && now-old.lastAttempt <= throttleForgetMillis
	attempts := 1
	if remembered {
		attempts = old.attempts + 1
	}
	var before int64
	if old != nil {
		before = old.touched
	}
	if attempts < throttleMaxFailures {
		return throttleEntry{
			attempts:        attempts,
			blockedUntil:    0,
			lastAttempt:     now,
			blocks:          blocks,
			touched:         now,
			previousTouched: before,
			refusalReported: false,
		}, 0
	}
	shift := min(blocks, throttleMaxBlocks)
	block := min(int64(throttleBlockMillis)<<shift, int64(throttleMaxBlockMillis))
	return throttleEntry{
		attempts:        0,
		blockedUntil:    now + block,
		lastAttempt:     now,
		blocks:          blocks + 1,
		touched:         now + block,
		previousTouched: before,
		refusalReported: false,
	}, 0
}

// firstRefusal reports whether this is the first refused attempt during the current block,
// letting the server emit one audit log line per block instead of one per retry.
func (t *loginThrottle) firstRefusal(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	e, ok := t.entries[key]
	if !ok || e.refusalReported {
		return false
	}
	e.refusalReported = true
	t.entries[key] = e
	return true
}

// takeBack undoes the latest counted attempt for key (and any block it just started).
func (t *loginThrottle) takeBack(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	e, ok := t.entries[key]
	if !ok {
		return
	}
	if e.blockedUntil > 0 {
		t.noRoomBefore = 0
		t.entries[key] = throttleEntry{
			attempts:        throttleMaxFailures - 1,
			blockedUntil:    0,
			lastAttempt:     e.lastAttempt,
			blocks:          e.blocks - 1,
			touched:         e.previousTouched,
			previousTouched: e.previousTouched,
			refusalReported: false,
		}
		return
	}
	attempts := e.attempts - 1
	if attempts <= 0 && e.blocks == 0 {
		delete(t.entries, key)
		return
	}
	t.entries[key] = throttleEntry{
		attempts:        max(attempts, 0),
		blockedUntil:    0,
		lastAttempt:     e.lastAttempt,
		blocks:          e.blocks,
		touched:         e.previousTouched,
		previousTouched: e.previousTouched,
		refusalReported: false,
	}
}

func (t *loginThrottle) makeRoomLocked(now int64) bool {
	if now < t.noRoomBefore {
		return false
	}
	for k, e := range t.entries {
		threshold := int64(throttleForgetMillis)
		if e.blocks > 0 {
			threshold = throttleResetMillis
		}
		if e.blockedUntil <= now && now-idleSince(e) > threshold {
			delete(t.entries, k)
		}
	}
	if len(t.entries) < t.capacity {
		return true
	}

	type candidate struct {
		key   string
		entry throttleEntry
	}
	var candidates []candidate
	for k, e := range t.entries {
		if _, isKept := t.kept[k]; isKept || e.blockedUntil > now {
			continue
		}
		candidates = append(candidates, candidate{key: k, entry: e})
	}
	if len(candidates) > 0 {
		slices.SortFunc(candidates, func(a, b candidate) int {
			if c := cmp.Compare(a.entry.blocks, b.entry.blocks); c != 0 {
				return c
			}
			if c := cmp.Compare(a.entry.attempts, b.entry.attempts); c != 0 {
				return c
			}
			return cmp.Compare(a.entry.lastAttempt, b.entry.lastAttempt)
		})
		evictLimit := min(max(1, t.capacity/10), len(candidates))
		for _, c := range candidates[:evictLimit] {
			delete(t.entries, c.key)
		}
		return true
	}

	var earliest int64
	found := false
	for k, e := range t.entries {
		if _, isKept := t.kept[k]; isKept {
			continue
		}
		if !found || e.blockedUntil < earliest {
			earliest = e.blockedUntil
			found = true
		}
	}
	if found {
		t.noRoomBefore = earliest
	} else {
		t.noRoomBefore = now
	}
	return false
}

func idleSince(e throttleEntry) int64 {
	if e.blocks > 0 {
		return e.touched
	}
	return e.lastAttempt
}

func (t *loginThrottle) size() int {
	t.mu.Lock()
	n := len(t.entries)
	t.mu.Unlock()
	return n
}
