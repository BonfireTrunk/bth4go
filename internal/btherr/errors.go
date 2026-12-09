package btherr

import (
	"errors"
	"fmt"
)

var (
	// ErrValidation indicates invalid request, schedule, cursor, or argument data.
	ErrValidation = errors.New("validation error")
	// ErrConfiguration indicates an invalid runtime, store, executor, or server configuration.
	ErrConfiguration = errors.New("configuration error")
	// ErrStore indicates a store failure, schema mismatch, or registry exhaustion.
	ErrStore = errors.New("store error")
	// ErrIDReused indicates a caller-allocated ID already belongs to a task with different content.
	ErrIDReused = errors.New("task id reused")
	// ErrData indicates a payload or step result could not be encoded or decoded.
	ErrData = errors.New("task data error")
	// ErrIllegalState indicates a call made in an invalid lifecycle state.
	ErrIllegalState = errors.New("illegal state")
)

// ValidationError reports invalid data supplied to a client, store, or admin call.
type ValidationError struct {
	Msg   string
	Cause error
}

// Validation returns a new ValidationError.
func Validation(msg string) error {
	return &ValidationError{Msg: msg}
}

// Validationf returns a formatted ValidationError.
func Validationf(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

// ValidationWrap returns a ValidationError wrapping cause.
func ValidationWrap(msg string, cause error) error {
	return &ValidationError{Msg: msg, Cause: cause}
}

func (e *ValidationError) Error() string {
	if e.Cause != nil && e.Msg != "" {
		return e.Msg + ": " + e.Cause.Error()
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return ErrValidation.Error()
}

func (e *ValidationError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrValidation, e.Cause}
	}
	return []error{ErrValidation}
}

// ConfigurationError reports an invalid runtime or builder setting.
type ConfigurationError struct {
	Msg   string
	Cause error
}

// Configuration returns a new ConfigurationError.
func Configuration(msg string) error {
	return &ConfigurationError{Msg: msg}
}

// Configurationf returns a formatted ConfigurationError.
func Configurationf(format string, args ...any) error {
	return &ConfigurationError{Msg: fmt.Sprintf(format, args...)}
}

// ConfigurationWrap returns a ConfigurationError wrapping cause.
func ConfigurationWrap(msg string, cause error) error {
	return &ConfigurationError{Msg: msg, Cause: cause}
}

func (e *ConfigurationError) Error() string {
	if e.Cause != nil && e.Msg != "" {
		return e.Msg + ": " + e.Cause.Error()
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return ErrConfiguration.Error()
}

func (e *ConfigurationError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrConfiguration, e.Cause}
	}
	return []error{ErrConfiguration}
}

// StoreError reports a store I/O failure, schema mismatch, or registry exhaustion.
type StoreError struct {
	Msg   string
	Cause error
}

// Store returns a new StoreError.
func Store(msg string) error {
	return &StoreError{Msg: msg}
}

// Storef returns a formatted StoreError.
func Storef(format string, args ...any) error {
	return &StoreError{Msg: fmt.Sprintf(format, args...)}
}

// StoreWrap returns a StoreError wrapping cause.
func StoreWrap(msg string, cause error) error {
	return &StoreError{Msg: msg, Cause: cause}
}

func (e *StoreError) Error() string {
	if e.Cause != nil && e.Msg != "" {
		return e.Msg + ": " + e.Cause.Error()
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return ErrStore.Error()
}

func (e *StoreError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrStore, e.Cause}
	}
	return []error{ErrStore}
}

// IDReusedError reports that a caller-supplied task ID already belongs to a different task.
type IDReusedError struct {
	TaskID int64
	Msg    string
}

// IDReused returns a new IDReusedError.
func IDReused(taskID int64, msg string) error {
	return &IDReusedError{TaskID: taskID, Msg: msg}
}

func (e *IDReusedError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return fmt.Sprintf("task id %d is already used by a different task", e.TaskID)
}

func (e *IDReusedError) Unwrap() error {
	return ErrIDReused
}

// DataError reports a payload or step result serialization or deserialization failure.
type DataError struct {
	Msg   string
	Cause error
}

// Data returns a new DataError.
func Data(msg string) error {
	return &DataError{Msg: msg}
}

// DataWrap returns a DataError wrapping cause.
func DataWrap(msg string, cause error) error {
	return &DataError{Msg: msg, Cause: cause}
}

func (e *DataError) Error() string {
	if e.Cause != nil && e.Msg != "" {
		return e.Msg + ": " + e.Cause.Error()
	}
	if e.Msg != "" {
		return e.Msg
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return ErrData.Error()
}

func (e *DataError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrData, e.Cause}
	}
	return []error{ErrData}
}

// UnreadableTaskError reports a stored task whose persisted data cannot be decoded.
// It intentionally does not unwrap ErrStore because retrying the read fails the same way.
type UnreadableTaskError struct {
	TaskID int64
	Msg    string
	Cause  error
}

// UnreadableTask returns a new UnreadableTaskError for taskID.
func UnreadableTask(taskID int64, msg string, cause error) error {
	return &UnreadableTaskError{TaskID: taskID, Msg: msg, Cause: cause}
}

func (e *UnreadableTaskError) Error() string {
	if e.Cause != nil && e.Msg != "" {
		return fmt.Sprintf("unreadable task %d: %s: %v", e.TaskID, e.Msg, e.Cause)
	}
	if e.Msg != "" {
		return fmt.Sprintf("unreadable task %d: %s", e.TaskID, e.Msg)
	}
	if e.Cause != nil {
		return fmt.Sprintf("unreadable task %d: %v", e.TaskID, e.Cause)
	}
	return fmt.Sprintf("unreadable task %d", e.TaskID)
}

func (e *UnreadableTaskError) Unwrap() error {
	return e.Cause
}

// IllegalStateError reports an operation called in an invalid lifecycle state.
type IllegalStateError struct {
	Msg string
}

// IllegalState returns a new IllegalStateError.
func IllegalState(msg string) error {
	return &IllegalStateError{Msg: msg}
}

func (e *IllegalStateError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return ErrIllegalState.Error()
}

func (e *IllegalStateError) Unwrap() error {
	return ErrIllegalState
}
