package spi

import (
	"maps"
	"slices"
	"time"
)

// TaskRecord is the persisted representation of a task exchanged across the store SPI.
// Nullable text fields use *string so empty strings ("") are distinct from unset (nil).
type TaskRecord struct {
	ID                int64
	Revision          int
	QueueID           int
	TypeID            int
	PayloadVersion    int
	State             TaskState
	Attempts          int
	MaxAttempts       int
	CreatedAt         *time.Time
	DueAt             *time.Time
	StateChangedAt    *time.Time
	EncodedPayload    *string
	RunnerID          *int
	LeaseUntil        *time.Time
	ClaimedAt         *time.Time
	Account           *string
	Headers           map[string]string
	UniqueKey         *string
	KeyKeep           *time.Duration
	KeyUntil          *time.Time
	RetryPolicy       *string
	ScheduleID        *string
	RetryOf           *int64
	StartBy           *time.Time
	MaxRunTime        *time.Duration
	CancelRequestedAt *time.Time
	CancelReason      *string
	Progress          *string
	Steps             map[string]StepResult
	Failures          []FailureInfo
}

// AsNew returns a copy of r cleared of run-only fields, matching ExecutionStore.Enqueue rules.
// A KeyKeep without a UniqueKey is dropped.
func (r TaskRecord) AsNew() TaskRecord {
	out := r.Clone()
	if out.UniqueKey == nil {
		out.KeyKeep = nil
	}
	out.Attempts = 0
	out.RunnerID = nil
	out.LeaseUntil = nil
	out.ClaimedAt = nil
	out.KeyUntil = nil
	out.CancelRequestedAt = nil
	out.CancelReason = nil
	out.Progress = nil
	out.Steps = nil
	out.Failures = nil
	return out
}

// LastFailure returns the most recent recorded failure, or nil if none exist.
func (r TaskRecord) LastFailure() *FailureInfo {
	if len(r.Failures) == 0 {
		return nil
	}
	f := r.Failures[len(r.Failures)-1]
	return &f
}

// Clone returns a deep copy of r so callers and stores do not alias pointers, slices, or maps.
func (r TaskRecord) Clone() TaskRecord {
	out := r
	out.CreatedAt = cloneTimePtr(r.CreatedAt)
	out.DueAt = cloneTimePtr(r.DueAt)
	out.StateChangedAt = cloneTimePtr(r.StateChangedAt)
	out.EncodedPayload = cloneStringPtr(r.EncodedPayload)
	out.RunnerID = cloneIntPtr(r.RunnerID)
	out.LeaseUntil = cloneTimePtr(r.LeaseUntil)
	out.ClaimedAt = cloneTimePtr(r.ClaimedAt)
	out.Account = cloneStringPtr(r.Account)
	if len(r.Headers) > 0 {
		out.Headers = maps.Clone(r.Headers)
	} else {
		out.Headers = nil
	}
	out.UniqueKey = cloneStringPtr(r.UniqueKey)
	out.KeyKeep = cloneDurationPtr(r.KeyKeep)
	out.KeyUntil = cloneTimePtr(r.KeyUntil)
	out.RetryPolicy = cloneStringPtr(r.RetryPolicy)
	out.ScheduleID = cloneStringPtr(r.ScheduleID)
	out.RetryOf = cloneInt64Ptr(r.RetryOf)
	out.StartBy = cloneTimePtr(r.StartBy)
	out.MaxRunTime = cloneDurationPtr(r.MaxRunTime)
	out.CancelRequestedAt = cloneTimePtr(r.CancelRequestedAt)
	out.CancelReason = cloneStringPtr(r.CancelReason)
	out.Progress = cloneStringPtr(r.Progress)
	if len(r.Steps) > 0 {
		out.Steps = make(map[string]StepResult, len(r.Steps))
		for k, v := range r.Steps {
			out.Steps[k] = StepResult{At: v.At, Result: cloneStringPtr(v.Result)}
		}
	} else {
		out.Steps = nil
	}
	if len(r.Failures) > 0 {
		out.Failures = make([]FailureInfo, len(r.Failures))
		for i, f := range r.Failures {
			out.Failures[i] = FailureInfo{
				Attempt: f.Attempt,
				At:      cloneTimePtr(f.At),
				Type:    cloneStringPtr(f.Type),
				Message: cloneStringPtr(f.Message),
				Stack:   cloneStringPtr(f.Stack),
			}
		}
	} else {
		out.Failures = nil
	}
	return out
}

func cloneTimePtr(p *time.Time) *time.Time {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneDurationPtr(p *time.Duration) *time.Duration {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// StringPtr returns a pointer to s.
//
//go:fix inline
func StringPtr(s string) *string { return new(s) }

// TimePtr returns a pointer to t.
//
//go:fix inline
func TimePtr(t time.Time) *time.Time { return new(t) }

// DurationPtr returns a pointer to d.
//
//go:fix inline
func DurationPtr(d time.Duration) *time.Duration { return new(d) }

// IntPtr returns a pointer to n.
//
//go:fix inline
func IntPtr(n int) *int { return new(n) }

// Int64Ptr returns a pointer to n.
//
//go:fix inline
func Int64Ptr(n int64) *int64 { return new(n) }

// CloneIntSlice returns a copy of s (nil when empty).
func CloneIntSlice(s []int) []int {
	if len(s) == 0 {
		return nil
	}
	return slices.Clone(s)
}
