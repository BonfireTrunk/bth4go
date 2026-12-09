package bth

import (
	"maps"
	"math/rand/v2"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// RetryDecision is returned by a RetryPolicy after a failed attempt.
type RetryDecision struct {
	Dead   bool
	Delay  time.Duration
	Reason string
}

// RetryAfter constructs a RetryDecision that retries after delay (negative delays become 0).
func RetryAfter(delay time.Duration) RetryDecision {
	if delay < 0 {
		delay = 0
	}
	return RetryDecision{Delay: delay}
}

// RetryDead constructs a RetryDecision that ends the task DEAD immediately with reason.
func RetryDead(reason string) RetryDecision {
	return RetryDecision{Dead: true, Reason: reason}
}

// RetryPolicy decides whether and when a failed task attempt should be retried.
// err is nil when the failure was a lease expiration detected by maintenance.
type RetryPolicy interface {
	Decide(task TaskView, err error) RetryDecision
}

// RetryPolicyFunc adapts a function to RetryPolicy.
type RetryPolicyFunc func(task TaskView, err error) RetryDecision

// Decide calls f(task, err).
func (f RetryPolicyFunc) Decide(task TaskView, err error) RetryDecision {
	return f(task, err)
}

// ExponentialRetry returns an exponential backoff policy with +/-20% jitter folded under cap.
func ExponentialRetry(base, cap time.Duration) (RetryPolicy, error) {
	baseMs, err := policyMillis(base, "base")
	if err != nil {
		return nil, err
	}
	capMs, err := policyMillis(cap, "cap")
	if err != nil {
		return nil, err
	}
	return RetryPolicyFunc(func(task TaskView, _ error) RetryDecision {
		doublings := min(62, max(1, task.Attempts())-1)
		var ms int64
		if baseMs <= capMs>>doublings {
			ms = baseMs << doublings
		} else {
			ms = capMs
		}
		jitter := int64(float64(ms) * 0.2 * (rand.Float64()*2 - 1))
		delay := ms + jitter
		if delay > capMs {
			delay = 2*capMs - delay
		}
		if delay < 0 {
			delay = 0
		}
		return RetryAfter(time.Duration(delay) * time.Millisecond)
	}), nil
}

// DefaultRetryPolicy returns exponential backoff starting at 1s, doubling up to 1h, with 20% jitter.
func DefaultRetryPolicy() RetryPolicy {
	p, err := ExponentialRetry(time.Second, time.Hour)
	if err != nil {
		panic(err)
	}
	return p
}

// FixedRetry returns a policy that always waits delay before retrying.
func FixedRetry(delay time.Duration) (RetryPolicy, error) {
	ms, err := policyMillis(delay, "delay")
	if err != nil {
		return nil, err
	}
	d := time.Duration(ms) * time.Millisecond
	return RetryPolicyFunc(func(_ TaskView, _ error) RetryDecision {
		return RetryAfter(d)
	}), nil
}

func policyMillis(d time.Duration, name string) (int64, error) {
	if d < 0 {
		return 0, btherr.Configuration(name + " cannot be negative")
	}
	if d > MaxTimeFromNow {
		d = MaxTimeFromNow
	}
	return d.Milliseconds(), nil
}

type retryPolicies struct {
	def   RetryPolicy
	named map[string]RetryPolicy
}

func newRetryPolicies(def RetryPolicy, named map[string]RetryPolicy) *retryPolicies {
	if def == nil {
		def = DefaultRetryPolicy()
	}
	return &retryPolicies{
		def:   def,
		named: maps.Clone(named),
	}
}

func (p *retryPolicies) defaultPolicy() RetryPolicy { return p.def }

func (p *retryPolicies) resolve(name *string) RetryPolicy {
	if name == nil {
		return p.def
	}
	return p.named[*name]
}
