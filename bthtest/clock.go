package bthtest

import (
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

var defaultClockStart = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

var _ spi.Clock = (*MutableClock)(nil)

// MutableClock is a thread-safe spi.Clock that only moves when explicitly updated by a test.
type MutableClock struct {
	mu  sync.Mutex
	now time.Time
}

// NewMutableClock returns a MutableClock starting at initial in UTC.
// If initial is zero, it starts at 2030-01-01T00:00:00Z.
func NewMutableClock(initial time.Time) *MutableClock {
	if initial.IsZero() {
		initial = defaultClockStart
	}
	return &MutableClock{now: initial.UTC()}
}

// Now returns the clock's current UTC instant.
func (c *MutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Set replaces the clock's current instant with t in UTC.
func (c *MutableClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

// Advance moves the clock forward (or backward when negative) by d.
func (c *MutableClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
