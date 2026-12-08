package spi

import (
	"fmt"
	"strings"
	"time"
)

// Clock supplies the current UTC instant. Tests inject a controllable clock.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

// SystemClock returns the default UTC wall clock.
func SystemClock() Clock { return systemClock{} }

// TaskState is the lifecycle state of a task. Its integer code is persisted by stores.
type TaskState int

const (
	StateQueued    TaskState = 0
	StateScheduled TaskState = 1
	StateLeased    TaskState = 2
	StateSucceeded TaskState = 3
	StateDead      TaskState = 4
	StateCancelled TaskState = 5
	StateExpired   TaskState = 6
)

var allStates = []TaskState{
	StateQueued,
	StateScheduled,
	StateLeased,
	StateSucceeded,
	StateDead,
	StateCancelled,
	StateExpired,
}

// AllTaskStates returns all seven task states in code order.
func AllTaskStates() []TaskState {
	out := make([]TaskState, len(allStates))
	copy(out, allStates)
	return out
}

// Code returns the persisted numeric state code (0..6).
func (s TaskState) Code() int { return int(s) }

// IsTerminal reports whether s is a finished state (SUCCEEDED, DEAD, CANCELLED, or EXPIRED).
func (s TaskState) IsTerminal() bool {
	return s >= StateSucceeded && s <= StateExpired
}

// String returns the canonical uppercase state name.
func (s TaskState) String() string {
	switch s {
	case StateQueued:
		return "QUEUED"
	case StateScheduled:
		return "SCHEDULED"
	case StateLeased:
		return "LEASED"
	case StateSucceeded:
		return "SUCCEEDED"
	case StateDead:
		return "DEAD"
	case StateCancelled:
		return "CANCELLED"
	case StateExpired:
		return "EXPIRED"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", int(s))
	}
}

// TaskStateFromCode decodes a persisted state code (0..6).
func TaskStateFromCode(code int) (TaskState, error) {
	if code < 0 || code >= len(allStates) {
		return 0, fmt.Errorf("unknown task state code %d", code)
	}
	return allStates[code], nil
}

// ParseTaskState parses a state name (case-sensitive canonical uppercase, matching bth4j).
func ParseTaskState(name string) (TaskState, error) {
	switch name {
	case "QUEUED":
		return StateQueued, nil
	case "SCHEDULED":
		return StateScheduled, nil
	case "LEASED":
		return StateLeased, nil
	case "SUCCEEDED":
		return StateSucceeded, nil
	case "DEAD":
		return StateDead, nil
	case "CANCELLED":
		return StateCancelled, nil
	case "EXPIRED":
		return StateExpired, nil
	default:
		return 0, fmt.Errorf("unknown task state %q", name)
	}
}

// FailureInfo records one failed task attempt.
type FailureInfo struct {
	Attempt int
	At      *time.Time
	Type    *string
	Message *string
	Stack   *string
}

// StepResult records one completed durable step of a task.
type StepResult struct {
	At     time.Time
	Result *string
}

// StateCounts holds task counts per state for one queue.
type StateCounts struct {
	Queued    int64
	Scheduled int64
	Leased    int64
	Succeeded int64
	Dead      int64
	Cancelled int64
	Expired   int64
}

// Of returns the count for the given state.
func (c StateCounts) Of(state TaskState) int64 {
	switch state {
	case StateQueued:
		return c.Queued
	case StateScheduled:
		return c.Scheduled
	case StateLeased:
		return c.Leased
	case StateSucceeded:
		return c.Succeeded
	case StateDead:
		return c.Dead
	case StateCancelled:
		return c.Cancelled
	case StateExpired:
		return c.Expired
	default:
		return 0
	}
}

// Add returns the element-wise sum of c and other.
func (c StateCounts) Add(other StateCounts) StateCounts {
	return StateCounts{
		Queued:    c.Queued + other.Queued,
		Scheduled: c.Scheduled + other.Scheduled,
		Leased:    c.Leased + other.Leased,
		Succeeded: c.Succeeded + other.Succeeded,
		Dead:      c.Dead + other.Dead,
		Cancelled: c.Cancelled + other.Cancelled,
		Expired:   c.Expired + other.Expired,
	}
}

// QueueInfo describes a registered queue and whether it is paused.
type QueueInfo struct {
	ID     int
	Name   string
	Paused bool
}

// CancelOutcome is the result of an operator cancel request.
type CancelOutcome int

const (
	CancelCancelled CancelOutcome = iota
	CancelRequested
	CancelNotFound
	CancelStale
	CancelFinished
)

// String returns the canonical name of the cancel outcome.
func (o CancelOutcome) String() string {
	switch o {
	case CancelCancelled:
		return "CANCELLED"
	case CancelRequested:
		return "REQUESTED"
	case CancelNotFound:
		return "NOT_FOUND"
	case CancelStale:
		return "STALE"
	case CancelFinished:
		return "FINISHED"
	default:
		return fmt.Sprintf("CancelOutcome(%d)", int(o))
	}
}

// RetryOutcome is the result of an operator retry request.
type RetryOutcome int

const (
	RetryRetried RetryOutcome = iota
	RetryNotFound
	RetryStale
	RetryNotRetryable
)

// String returns the canonical name of the retry outcome.
func (o RetryOutcome) String() string {
	switch o {
	case RetryRetried:
		return "RETRIED"
	case RetryNotFound:
		return "NOT_FOUND"
	case RetryStale:
		return "STALE"
	case RetryNotRetryable:
		return "NOT_RETRYABLE"
	default:
		return fmt.Sprintf("RetryOutcome(%d)", int(o))
	}
}

// DeleteOutcome is the result of an operator delete request.
type DeleteOutcome int

const (
	DeleteDeleted DeleteOutcome = iota
	DeleteNotFound
	DeleteStale
	DeleteLeased
)

// String returns the canonical name of the delete outcome.
func (o DeleteOutcome) String() string {
	switch o {
	case DeleteDeleted:
		return "DELETED"
	case DeleteNotFound:
		return "NOT_FOUND"
	case DeleteStale:
		return "STALE"
	case DeleteLeased:
		return "LEASED"
	default:
		return fmt.Sprintf("DeleteOutcome(%d)", int(o))
	}
}

// PutScheduleOutcome indicates whether PutSchedule created, changed, or left a definition unchanged.
type PutScheduleOutcome int

const (
	PutScheduleCreated PutScheduleOutcome = iota
	PutScheduleChanged
	PutScheduleUnchanged
)

// String returns the canonical name of the outcome.
func (o PutScheduleOutcome) String() string {
	switch o {
	case PutScheduleCreated:
		return "CREATED"
	case PutScheduleChanged:
		return "CHANGED"
	case PutScheduleUnchanged:
		return "UNCHANGED"
	default:
		return fmt.Sprintf("PutScheduleOutcome(%d)", int(o))
	}
}

// PutScheduleResult is returned by ScheduleStore.PutSchedule and TaskClient.PutSchedule.
type PutScheduleResult struct {
	Outcome    PutScheduleOutcome
	NextFireAt time.Time
}

// ScheduleOutcome is the result of an operator schedule mutation (pause, resume, trigger, delete).
type ScheduleOutcome int

const (
	ScheduleApplied ScheduleOutcome = iota
	ScheduleNotFound
	ScheduleStale
)

// String returns the canonical name of the schedule outcome.
func (o ScheduleOutcome) String() string {
	switch o {
	case ScheduleApplied:
		return "APPLIED"
	case ScheduleNotFound:
		return "NOT_FOUND"
	case ScheduleStale:
		return "STALE"
	default:
		return fmt.Sprintf("ScheduleOutcome(%d)", int(o))
	}
}

// CompareScheduleID orders schedule IDs by UTF-8 byte order (identical to Unicode code point order).
func CompareScheduleID(a, b string) int {
	return strings.Compare(a, b)
}
