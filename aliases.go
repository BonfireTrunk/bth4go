package bth

import (
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/cron"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

// Clock supplies the current UTC instant.
type Clock = spi.Clock

// SystemClock returns the default UTC wall clock.
func SystemClock() Clock { return spi.SystemClock() }

// TaskState is the lifecycle state of a task.
type TaskState = spi.TaskState

const (
	StateQueued    = spi.StateQueued
	StateScheduled = spi.StateScheduled
	StateLeased    = spi.StateLeased
	StateSucceeded = spi.StateSucceeded
	StateDead      = spi.StateDead
	StateCancelled = spi.StateCancelled
	StateExpired   = spi.StateExpired
)

// AllTaskStates returns all seven task states in code order.
func AllTaskStates() []TaskState { return spi.AllTaskStates() }

// TaskStateFromCode decodes a persisted state code (0..6).
func TaskStateFromCode(code int) (TaskState, error) { return spi.TaskStateFromCode(code) }

// ParseTaskState parses a canonical uppercase state name.
func ParseTaskState(name string) (TaskState, error) { return spi.ParseTaskState(name) }

// FailureInfo records one failed task attempt.
type FailureInfo = spi.FailureInfo

// StepResult records one completed durable step of a task.
type StepResult = spi.StepResult

// StateCounts holds task counts per state for one queue.
type StateCounts = spi.StateCounts

// QueueInfo describes a registered queue and whether it is paused.
type QueueInfo = spi.QueueInfo

// CancelOutcome is the result of an operator cancel request.
type CancelOutcome = spi.CancelOutcome

const (
	CancelCancelled = spi.CancelCancelled
	CancelRequested = spi.CancelRequested
	CancelNotFound  = spi.CancelNotFound
	CancelStale     = spi.CancelStale
	CancelFinished  = spi.CancelFinished
)

// RetryOutcome is the result of an operator retry request.
type RetryOutcome = spi.RetryOutcome

const (
	RetryRetried      = spi.RetryRetried
	RetryNotFound     = spi.RetryNotFound
	RetryStale        = spi.RetryStale
	RetryNotRetryable = spi.RetryNotRetryable
)

// DeleteOutcome is the result of an operator delete request.
type DeleteOutcome = spi.DeleteOutcome

const (
	DeleteDeleted  = spi.DeleteDeleted
	DeleteNotFound = spi.DeleteNotFound
	DeleteStale    = spi.DeleteStale
	DeleteLeased   = spi.DeleteLeased
)

// PutScheduleOutcome indicates whether PutSchedule created, changed, or left a definition unchanged.
type PutScheduleOutcome = spi.PutScheduleOutcome

const (
	PutScheduleCreated   = spi.PutScheduleCreated
	PutScheduleChanged   = spi.PutScheduleChanged
	PutScheduleUnchanged = spi.PutScheduleUnchanged
)

// PutScheduleResult is returned by PutSchedule.
type PutScheduleResult = spi.PutScheduleResult

// ScheduleOutcome is the result of an operator schedule mutation.
type ScheduleOutcome = spi.ScheduleOutcome

const (
	ScheduleApplied  = spi.ScheduleApplied
	ScheduleNotFound = spi.ScheduleNotFound
	ScheduleStale    = spi.ScheduleStale
)

// Category error sentinels matching bth4j exception hierarchy.
var (
	ErrValidation    = btherr.ErrValidation
	ErrConfiguration = btherr.ErrConfiguration
	ErrStore         = btherr.ErrStore
	ErrIDReused      = btherr.ErrIDReused
	ErrData          = btherr.ErrData
	ErrIllegalState  = btherr.ErrIllegalState
)

// Typed errors re-exported from internal/btherr.
type (
	ValidationError     = btherr.ValidationError
	ConfigurationError  = btherr.ConfigurationError
	StoreError          = btherr.StoreError
	IDReusedError       = btherr.IDReusedError
	DataError           = btherr.DataError
	UnreadableTaskError = btherr.UnreadableTaskError
	IllegalStateError   = btherr.IllegalStateError
)

// ValidateCron validates a 5-field Unix cron expression.
func ValidateCron(expression string) error { return cron.Validate(expression) }

// NextCron returns the next fire time strictly after the given instant in loc (UTC when nil).
func NextCron(expression string, after time.Time, loc *time.Location) (time.Time, bool, error) {
	return cron.Next(expression, after, loc)
}

// NextCronUTC returns the next fire time strictly after the given instant in UTC.
func NextCronUTC(expression string, after time.Time) (time.Time, bool, error) {
	return cron.NextUTC(expression, after)
}

// FormatISODuration formats a duration in ISO-8601 notation (e.g. "PT5M").
func FormatISODuration(d time.Duration) string {
	return timeutil.FormatISODuration(d)
}
