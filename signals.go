package bth

import (
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"time"
	"unicode/utf8"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
)

// ErrCancelled is the sentinel returned by CheckCancelled when cancellation was requested.
var ErrCancelled = errors.New("task cancelled")

// ErrLeaseLost is the sentinel returned by CheckCancelled or step writes when the lease was lost.
var ErrLeaseLost = errors.New("task lease lost")

// RescheduleError signals that a task should be rescheduled after Delay without consuming an attempt.
type RescheduleError struct {
	Delay time.Duration
}

// Reschedule returns a RescheduleError for delay. Negative delays return a ValidationError.
func Reschedule(delay time.Duration) error {
	if delay < 0 {
		return btherr.Validation("reschedule delay cannot be negative")
	}
	return &RescheduleError{Delay: delay}
}

func (e *RescheduleError) Error() string {
	return fmt.Sprintf("reschedule task after %s", e.Delay)
}

// UnrecoverableError signals that a task must end DEAD immediately without further retries.
type UnrecoverableError struct {
	Msg   string
	Cause error
}

// Unrecoverable returns an UnrecoverableError with message msg.
func Unrecoverable(msg string) error {
	return &UnrecoverableError{Msg: msg}
}

// UnrecoverableErr wraps err as an UnrecoverableError.
func UnrecoverableErr(err error) error {
	if err == nil {
		return &UnrecoverableError{Msg: "unrecoverable error"}
	}
	return &UnrecoverableError{Msg: err.Error(), Cause: err}
}

func (e *UnrecoverableError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return "unrecoverable error"
}

func (e *UnrecoverableError) Unwrap() error {
	return e.Cause
}

// CancelledError signals that a processor stopped because cancellation was requested.
type CancelledError struct {
	Reason string
}

// NewCancelledError creates a CancelledError with reason.
func NewCancelledError(reason string) error {
	return &CancelledError{Reason: reason}
}

func (e *CancelledError) Error() string {
	if e.Reason != "" {
		return e.Reason
	}
	return ErrCancelled.Error()
}

func (e *CancelledError) Unwrap() error {
	return ErrCancelled
}

// LeaseLostError signals that the runner knows this attempt's lease was lost.
type LeaseLostError struct {
	Msg string
}

// NewLeaseLostError creates a LeaseLostError with msg.
func NewLeaseLostError(msg string) error {
	return &LeaseLostError{Msg: msg}
}

func (e *LeaseLostError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return ErrLeaseLost.Error()
}

func (e *LeaseLostError) Unwrap() error {
	return ErrLeaseLost
}

// FailureDetail controls how much error detail is stored, logged, and sent in events.
type FailureDetail int

const (
	// FailureDetailFull records the error type name, message, and stack trace.
	FailureDetailFull FailureDetail = iota
	// FailureDetailTypeOnly records only the error type name (equivalent to bth4j CLASS_NAME_ONLY).
	FailureDetailTypeOnly
)

// RedactedFailure is placed in TaskEvent when FailureDetailTypeOnly is configured.
type RedactedFailure struct {
	TypeName string
}

func (e *RedactedFailure) Error() string {
	return e.TypeName
}

const (
	maxFailureMessage = 2 * 1024
	maxFailureStack   = 16 * 1024
)

func errorTypeName(err error) string {
	if err == nil {
		return ""
	}
	t := reflect.TypeOf(err)
	if t.Kind() == reflect.Pointer {
		return t.Elem().PkgPath() + "." + t.Elem().Name()
	}
	if t.PkgPath() != "" {
		return t.PkgPath() + "." + t.Name()
	}
	return t.String()
}

func failureInfoFromErr(detail FailureDetail, attempt int, at time.Time, err error, stack string) FailureInfo {
	typ := errorTypeName(err)
	atUTC := at.UTC()
	if detail == FailureDetailTypeOnly {
		return FailureInfo{
			Attempt: attempt,
			At:      &atUTC,
			Type:    &typ,
		}
	}
	msg := storedtext.Clean(truncateRunes(err.Error(), maxFailureMessage))
	if stack == "" {
		stack = string(debug.Stack())
	}
	cleanStack := storedtext.Clean(truncateRunes(stack, maxFailureStack))
	return FailureInfo{
		Attempt: attempt,
		At:      &atUTC,
		Type:    &typ,
		Message: &msg,
		Stack:   &cleanStack,
	}
}

func eventError(detail FailureDetail, err error) error {
	if err == nil {
		return nil
	}
	if detail == FailureDetailTypeOnly {
		return &RedactedFailure{TypeName: errorTypeName(err)}
	}
	return err
}

func failureText(detail FailureDetail, err error) string {
	if err == nil {
		return ""
	}
	if detail == FailureDetailTypeOnly {
		return errorTypeName(err)
	}
	return err.Error()
}

func truncateRunes(s string, maxLen int) string {
	if utf8.RuneCountInString(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	n := 0
	for i := range s {
		if n == maxLen-3 {
			return s[:i] + "..."
		}
		n++
	}
	return s
}
