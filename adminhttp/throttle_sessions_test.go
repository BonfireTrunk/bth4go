package adminhttp

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/bthtest"
)

func newTestClock() *bthtest.MutableClock {
	return bthtest.NewMutableClock(time.UnixMilli(1_800_000_000_000).UTC())
}

func failFive(t *testing.T, throttle *loginThrottle, key string) int64 {
	t.Helper()
	for i := range 5 {
		if wait := throttle.attempt(key); wait != 0 {
			t.Fatalf("attempt %d: got wait=%d, want 0", i+1, wait)
		}
	}
	return throttle.attempt(key)
}

func TestLoginThrottleForgetAndBackoff(t *testing.T) {
	t.Parallel()

	t.Run("failures forgotten after fifteen minutes of quiet", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		for range 4 {
			if w := throttle.attempt("a"); w != 0 {
				t.Fatalf("got wait=%d, want 0", w)
			}
		}
		clock.Advance(15*time.Minute + time.Millisecond)

		for i := range 4 {
			if w := throttle.attempt("a"); w != 0 {
				t.Fatalf("attempt %d after pause: got wait=%d, want 0", i+1, w)
			}
		}
		clock.Advance(15 * time.Minute)
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("fifth within 15m of fourth: got wait=%d, want 0", w)
		}
		if w := throttle.attempt("a"); w <= 0 {
			t.Fatalf("expected block after 5th failure, got %d", w)
		}
	})

	t.Run("each further block doubles up to fifteen minutes", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		expected := []int64{10, 20, 40, 80, 160, 320, 640, 900, 900, 900}
		for _, secs := range expected {
			if got := failFive(t, throttle, "a"); got != secs*1000 {
				t.Fatalf("got block %d ms, want %d ms", got, secs*1000)
			}
			clock.Advance(time.Duration(secs)*time.Second + time.Millisecond)
		}
	})

	t.Run("resets to 10s after 15 quiet minutes and not before", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		for i := range 3 {
			failFive(t, throttle, "a")
			clock.Advance(time.Duration(10<<i)*time.Second + time.Millisecond)
		}
		failFive(t, throttle, "a")
		clock.Advance(80*time.Second + 15*time.Minute - time.Millisecond)
		if got := failFive(t, throttle, "a"); got != 160_000 {
			t.Fatalf("got %d, want 160000", got)
		}
		clock.Advance(160*time.Second + 15*time.Minute + time.Millisecond)
		if got := failFive(t, throttle, "a"); got != 10_000 {
			t.Fatalf("got %d, want 10000", got)
		}
	})

	t.Run("attempts against active block neither lengthen nor move next block", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		if got := failFive(t, throttle, "a"); got != 10_000 {
			t.Fatalf("got %d, want 10000", got)
		}
		for i := range 50 {
			clock.Advance(100 * time.Millisecond)
			want := int64(10_000 - (i+1)*100)
			if got := throttle.attempt("a"); got != want {
				t.Fatalf("step %d: got %d, want %d", i, got, want)
			}
		}
		clock.Advance(5001 * time.Millisecond)
		if got := failFive(t, throttle, "a"); got != 20_000 {
			t.Fatalf("got %d, want 20000", got)
		}
	})

	t.Run("takeBack undoes only its own attempt and preserves prior failures", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		for range 3 {
			if w := throttle.attempt("a"); w != 0 {
				t.Fatalf("got %d", w)
			}
		}
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("got %d", w)
		}
		throttle.takeBack("a")
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("4th failure: got %d", w)
		}
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("5th attempt: got %d", w)
		}
		throttle.takeBack("a")
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("block should be lifted after takeBack, got %d", w)
		}
		if w := throttle.attempt("a"); w <= 0 {
			t.Fatalf("prior failures must still count, got %d", w)
		}
	})

	t.Run("successful login neither keeps nor drops step", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		failFive(t, throttle, "a")
		clock.Advance(11 * time.Second)
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("got %d", w)
		}
		throttle.takeBack("a")
		if got := failFive(t, throttle, "a"); got != 20_000 {
			t.Fatalf("step should be kept: got %d, want 20000", got)
		}

		clock.Advance(21*time.Second + 14*time.Minute)
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("got %d", w)
		}
		throttle.takeBack("a")
		clock.Advance(2 * time.Minute)
		if got := failFive(t, throttle, "a"); got != 10_000 {
			t.Fatalf("success must not hold step: got %d, want 10000", got)
		}
	})

	t.Run("takeBack on fifth attempt leaves step unchanged", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		failFive(t, throttle, "a")
		clock.Advance(11 * time.Second)
		for range 4 {
			if w := throttle.attempt("a"); w != 0 {
				t.Fatalf("got %d", w)
			}
		}
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("got %d", w)
		}
		throttle.takeBack("a")
		if w := throttle.attempt("a"); w != 0 {
			t.Fatalf("lifted block: got %d", w)
		}
		if got := throttle.attempt("a"); got != 20_000 {
			t.Fatalf("got %d, want 20000", got)
		}
	})

	t.Run("firstRefusal fires once per block", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		if got := failFive(t, throttle, "key"); got != 10_000 {
			t.Fatalf("got %d", got)
		}
		if !throttle.firstRefusal("key") {
			t.Fatal("expected firstRefusal=true")
		}
		if w := throttle.attempt("key"); w <= 0 {
			t.Fatalf("expected positive wait, got %d", w)
		}
		if throttle.firstRefusal("key") {
			t.Fatal("expected firstRefusal=false on repeat")
		}
		clock.Advance(10*time.Second + time.Millisecond)
		if got := failFive(t, throttle, "key"); got != 20_000 {
			t.Fatalf("got %d", got)
		}
		if !throttle.firstRefusal("key") {
			t.Fatal("expected firstRefusal=true on next block")
		}
		if throttle.firstRefusal("key") {
			t.Fatal("expected firstRefusal=false on second check")
		}
		if throttle.firstRefusal("never-seen") {
			t.Fatal("expected false for unknown key")
		}
	})

	t.Run("long block of one key unaffected by other keys", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		for i := range 3 {
			failFive(t, throttle, "alice")
			clock.Advance(time.Duration(10<<i)*time.Second + time.Millisecond)
		}
		if got := failFive(t, throttle, "alice"); got != 80_000 {
			t.Fatalf("got %d, want 80000", got)
		}
		if w := throttle.attempt("victor"); w != 0 {
			t.Fatalf("got %d", w)
		}
		throttle.takeBack("victor")
		if got := throttle.attempt("alice"); got != 80_000 {
			t.Fatalf("got %d, want 80000", got)
		}
		throttle.takeBack("alice-never-seen")
		if got := throttle.attempt("alice"); got != 80_000 {
			t.Fatalf("got %d, want 80000", got)
		}
	})
}

func TestLoginThrottleEvictionAndConcurrency(t *testing.T) {
	t.Parallel()

	t.Run("evicts oldest among equal failure counts while preserving active blocks", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, 100)
		for range 5 {
			throttle.attempt("blocked")
		}
		throttle.attempt("old")
		clock.Advance(time.Millisecond)
		for i := 1; i < 98; i++ {
			throttle.attempt(fmt.Sprintf("addr-%d", i))
		}
		clock.Advance(time.Millisecond)
		throttle.attempt("new")
		clock.Advance(time.Millisecond)
		throttle.attempt("one-more")

		if w := throttle.attempt("blocked"); w <= 0 {
			t.Fatalf("active block must stay, got %d", w)
		}
		for i := range 5 {
			if w := throttle.attempt("old"); w != 0 {
				t.Fatalf("old should have been evicted (attempt %d got %d)", i+1, w)
			}
		}
		for i := range 4 {
			if w := throttle.attempt("new"); w != 0 {
				t.Fatalf("new should remain (attempt %d got %d)", i+1, w)
			}
		}
		if w := throttle.attempt("new"); w <= 0 {
			t.Fatalf("new should block on 5th total failure, got %d", w)
		}
	})

	t.Run("key near block outlives single-attempt keys", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, 100)
		for range 4 {
			throttle.attempt("guessed")
		}
		clock.Advance(time.Millisecond)
		for i := range 99 {
			throttle.attempt(fmt.Sprintf("made-up-%d", i))
		}
		clock.Advance(time.Millisecond)
		throttle.attempt("one-more")

		if w := throttle.attempt("guessed"); w != 0 {
			t.Fatalf("5th failure: got %d", w)
		}
		if got := throttle.attempt("guessed"); got != 10_000 {
			t.Fatalf("got %d, want 10000", got)
		}
	})

	t.Run("kept key stays while unkept peer is evicted", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, map[string]struct{}{"real": {}}, 100)
		for range 4 {
			throttle.attempt("real")
			throttle.attempt("made-up")
		}
		clock.Advance(time.Millisecond)
		for key := range 98 {
			for range 4 {
				throttle.attempt(fmt.Sprintf("flood-%d", key))
			}
		}
		throttle.attempt("one-more")

		if w := throttle.attempt("real"); w != 0 {
			t.Fatalf("got %d", w)
		}
		if got := throttle.attempt("real"); got != 10_000 {
			t.Fatalf("got %d, want 10000", got)
		}
		for range 5 {
			if w := throttle.attempt("made-up"); w != 0 {
				t.Fatalf("made-up should have been evicted, got %d", w)
			}
		}
	})

	t.Run("full of blocked keys lets unkept through uncounted while kept still counts", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, map[string]struct{}{"real": {}}, 3)
		for _, k := range []string{"a", "b", "c"} {
			for range 5 {
				throttle.attempt(k)
			}
		}
		for range 12 {
			if w := throttle.attempt("d"); w != 0 {
				t.Fatalf("expected uncounted 0, got %d", w)
			}
		}
		if throttle.size() != 3 {
			t.Fatalf("size=%d, want 3", throttle.size())
		}
		if w := throttle.attempt("a"); w <= 0 {
			t.Fatalf("block must stay, got %d", w)
		}
		for range 5 {
			if w := throttle.attempt("real"); w != 0 {
				t.Fatalf("got %d", w)
			}
		}
		if got := throttle.attempt("real"); got != 10_000 {
			t.Fatalf("kept key must block, got %d", got)
		}
		if throttle.size() != 4 {
			t.Fatalf("size=%d, want 4", throttle.size())
		}
		clock.Advance(11 * time.Second)
		for range 5 {
			throttle.attempt("d")
		}
		if w := throttle.attempt("d"); w <= 0 {
			t.Fatalf("d should be counted again once block expired, got %d", w)
		}
		if throttle.size() > 4 {
			t.Fatalf("size=%d, want <= 4", throttle.size())
		}
	})

	t.Run("flooding preserves block history and active blocks", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, 100)
		for i := range 2 {
			failFive(t, throttle, "history")
			clock.Advance(time.Duration(10<<i)*time.Second + time.Millisecond)
		}
		if got := failFive(t, throttle, "blocked"); got != 10_000 {
			t.Fatalf("got %d", got)
		}
		clock.Advance(40*time.Second + time.Millisecond)
		if got := failFive(t, throttle, "blocked"); got != 20_000 {
			t.Fatalf("got %d", got)
		}
		for i := range 1000 {
			throttle.attempt(fmt.Sprintf("flood-%d", i))
			if i%100 == 0 {
				clock.Advance(time.Millisecond)
			}
		}
		if w := throttle.attempt("blocked"); w <= 0 {
			t.Fatalf("active block must stay, got %d", w)
		}
		for range 4 {
			if w := throttle.attempt("history"); w != 0 {
				t.Fatalf("got %d", w)
			}
		}
		if w := throttle.attempt("history"); w != 0 {
			t.Fatalf("got %d", w)
		}
		if got := throttle.attempt("history"); got != 40_000 {
			t.Fatalf("history step must remain: got %d, want 40000", got)
		}
	})

	t.Run("concurrent attempts cannot bypass block", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, defaultLoginThrottleCapacity)
		var allowed atomic.Int32
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() {
				<-start
				if throttle.attempt("10.0.0.1") == 0 {
					allowed.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		if allowed.Load() != 5 {
			t.Fatalf("allowed=%d, want 5", allowed.Load())
		}
		if w := throttle.attempt("10.0.0.1"); w <= 0 {
			t.Fatalf("expected positive wait, got %d", w)
		}
	})

	t.Run("concurrent first attempts cannot exceed capacity", func(t *testing.T) {
		clock := newTestClock()
		throttle := newLoginThrottle(clock, nil, 8)
		for i := range 8 {
			throttle.attempt(fmt.Sprintf("known-%d", i))
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range 64 {
			key := fmt.Sprintf("new-%d", i)
			wg.Go(func() {
				<-start
				throttle.attempt(key)
			})
		}
		close(start)
		wg.Wait()
		if throttle.size() != 8 {
			t.Fatalf("size=%d, want 8", throttle.size())
		}
	})
}

func TestSessionsLifecycleAndCaps(t *testing.T) {
	t.Parallel()

	t.Run("concurrent creation never exceeds global cap", func(t *testing.T) {
		clock := newTestClock()
		s := newSessions(clock, time.Hour, 10)
		var wg sync.WaitGroup
		for range 200 {
			wg.Go(func() {
				if _, err := s.create("u", RoleAdmin); err != nil {
					t.Errorf("create: %v", err)
				}
			})
		}
		wg.Wait()
		if s.size() != 10 {
			t.Fatalf("size=%d, want 10", s.size())
		}
	})

	t.Run("per-user cap evicts only that user's oldest sessions", func(t *testing.T) {
		clock := newTestClock()
		s := newSessions(clock, time.Hour, 1000)
		admin, err := s.create("admin", RoleAdmin)
		if err != nil {
			t.Fatalf("create admin: %v", err)
		}
		clock.Advance(time.Second)
		firstViewer, err := s.create("viewer", RoleViewer)
		if err != nil {
			t.Fatalf("create viewer: %v", err)
		}
		for range 2 * sessionsPerUser {
			clock.Advance(time.Second)
			if _, err := s.create("viewer", RoleViewer); err != nil {
				t.Fatalf("create viewer: %v", err)
			}
		}
		if s.size() != 1+sessionsPerUser {
			t.Fatalf("size=%d, want %d", s.size(), 1+sessionsPerUser)
		}
		if s.find(admin.token) == nil {
			t.Fatal("admin session should not have been evicted")
		}
		if s.find(firstViewer.token) != nil {
			t.Fatal("firstViewer should have been evicted")
		}
	})

	t.Run("sign-in drops expired sessions even when recently used", func(t *testing.T) {
		clock := newTestClock()
		s := newSessions(clock, time.Hour, 1000)
		used, err := s.create("a", RoleAdmin)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		clock.Advance(59 * time.Minute)
		if s.find(used.token) == nil {
			t.Fatal("expected session valid at 59m")
		}
		clock.Advance(time.Minute)
		if _, err := s.create("b", RoleAdmin); err != nil {
			t.Fatalf("create b: %v", err)
		}
		if s.size() != 1 {
			t.Fatalf("size=%d, want 1", s.size())
		}
	})

	t.Run("global cap evicts oldest session", func(t *testing.T) {
		clock := newTestClock()
		s := newSessions(clock, time.Hour, 3)
		first, _ := s.create("a", RoleAdmin)
		clock.Advance(time.Second)
		_, _ = s.create("b", RoleAdmin)
		clock.Advance(time.Second)
		_, _ = s.create("c", RoleAdmin)
		clock.Advance(time.Second)
		newest, _ := s.create("d", RoleAdmin)

		if s.size() != 3 {
			t.Fatalf("size=%d, want 3", s.size())
		}
		if s.find(first.token) != nil {
			t.Fatal("first session should be evicted")
		}
		if s.find(newest.token) == nil {
			t.Fatal("newest session should exist")
		}
	})
}
