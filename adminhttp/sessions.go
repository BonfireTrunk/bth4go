package adminhttp

import (
	"crypto/rand"
	"encoding/base64"
	"slices"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go"
)

const (
	sessionsPerUser = 20
	maxSessions     = 1000
)

type session struct {
	token   string
	csrf    string
	user    string
	role    Role
	created int64
}

// sessions stores in-memory operator sessions with a fixed TTL from sign-in (requests do not
// extend it), a per-user cap so one account cannot evict others, and a global cap.
//
// TODO(security): Sessions are held in memory for a single-instance embedded operator dashboard.
// For multi-instance or multi-user production deployments, place the admin server behind an
// authenticating reverse proxy (e.g. OAuth2/OIDC proxy with MFA) or a shared session store.
type sessions struct {
	mu        sync.Mutex
	byToken   map[string]*session
	clock     bth.Clock
	ttlMillis int64
	max       int
}

func newSessions(clock bth.Clock, ttl time.Duration, maxCap int) *sessions {
	return &sessions{
		byToken:   make(map[string]*session),
		clock:     clock,
		ttlMillis: ttl.Milliseconds(),
		max:       maxCap,
	}
}

func (s *sessions) create(user string, role Role) (*session, error) {
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	csrf, err := randomToken()
	if err != nil {
		return nil, err
	}
	now := s.clock.Now().UnixMilli()
	sess := &session{
		token:   token,
		csrf:    csrf,
		user:    user,
		role:    role,
		created: now,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for k, existing := range s.byToken {
		if now-existing.created >= s.ttlMillis {
			delete(s.byToken, k)
		}
	}

	var own []*session
	for _, existing := range s.byToken {
		if existing.user == user {
			own = append(own, existing)
		}
	}
	if len(own) >= sessionsPerUser {
		slices.SortFunc(own, func(a, b *session) int {
			if a.created < b.created {
				return -1
			}
			if a.created > b.created {
				return 1
			}
			return 0
		})
		evictCount := len(own) - sessionsPerUser + 1
		for _, old := range own[:evictCount] {
			delete(s.byToken, old.token)
		}
	}

	for len(s.byToken) >= s.max {
		var oldest *session
		for _, existing := range s.byToken {
			if oldest == nil || existing.created < oldest.created {
				oldest = existing
			}
		}
		if oldest == nil {
			break
		}
		delete(s.byToken, oldest.token)
	}

	s.byToken[sess.token] = sess
	return sess, nil
}

// find returns the live session for token, or nil if unknown or expired.
func (s *sessions) find(token string) *session {
	if token == "" {
		return nil
	}
	now := s.clock.Now().UnixMilli()
	s.mu.Lock()
	defer s.mu.Unlock()

	sess, ok := s.byToken[token]
	if !ok {
		return nil
	}
	if now-sess.created >= s.ttlMillis {
		delete(s.byToken, token)
		return nil
	}
	return sess
}

func (s *sessions) remove(token string) {
	if token == "" {
		return
	}
	s.mu.Lock()
	delete(s.byToken, token)
	s.mu.Unlock()
}

func (s *sessions) size() int {
	s.mu.Lock()
	n := len(s.byToken)
	s.mu.Unlock()
	return n
}

func randomToken() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf[:]), nil
}
