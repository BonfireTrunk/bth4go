package spi

import (
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

// MaxTimeFromNow is the furthest instant or duration accepted by stores (36,525 days).
const MaxTimeFromNow = timeutil.MaxTimeFromNow

// Error sentinels and typed errors exposed for store implementations.
var (
	ErrValidation    = btherr.ErrValidation
	ErrConfiguration = btherr.ErrConfiguration
	ErrStore         = btherr.ErrStore
	ErrIllegalState  = btherr.ErrIllegalState
)

type (
	ValidationError     = btherr.ValidationError
	ConfigurationError  = btherr.ConfigurationError
	StoreError          = btherr.StoreError
	UnreadableTaskError = btherr.UnreadableTaskError
)

// Validation returns a ValidationError.
func Validation(msg string) error { return btherr.Validation(msg) }

// Validationf returns a formatted ValidationError.
func Validationf(format string, args ...any) error { return btherr.Validationf(format, args...) }

// Configuration returns a ConfigurationError.
func Configuration(msg string) error { return btherr.Configuration(msg) }

// Configurationf returns a formatted ConfigurationError.
func Configurationf(format string, args ...any) error { return btherr.Configurationf(format, args...) }

// StoreErr returns a StoreError.
func StoreErr(msg string) error { return btherr.Store(msg) }

// StoreErrorf returns a formatted StoreError.
func StoreErrorf(format string, args ...any) error { return btherr.Storef(format, args...) }

// StoreWrap returns a StoreError wrapping cause.
func StoreWrap(msg string, cause error) error { return btherr.StoreWrap(msg, cause) }

// UnreadableTask returns an UnreadableTaskError for taskID.
func UnreadableTask(taskID int64, msg string, cause error) error {
	return btherr.UnreadableTask(taskID, msg, cause)
}

// TruncateMillis floors t to whole UTC milliseconds.
func TruncateMillis(t time.Time) time.Time { return timeutil.TruncateMillis(t) }

// TruncateMillisPtr returns a millisecond-truncated copy of t, or nil.
func TruncateMillisPtr(t *time.Time) *time.Time { return timeutil.TruncateMillisPtr(t) }

// TruncateDurationMillis truncates d to whole milliseconds.
func TruncateDurationMillis(d time.Duration) time.Duration { return timeutil.TruncateDurationMillis(d) }

// TruncateDurationMillisPtr returns a millisecond-truncated copy of d, or nil.
func TruncateDurationMillisPtr(d *time.Duration) *time.Duration {
	return timeutil.TruncateDurationMillisPtr(d)
}

// FormatISOInstant formats t in UTC ISO-8601 notation matching Java Instant.toString().
func FormatISOInstant(t time.Time) string { return timeutil.FormatISOInstant(t) }

// ParseISOInstant parses an RFC3339 / ISO-8601 instant string into UTC.
func ParseISOInstant(s string) (time.Time, error) { return timeutil.ParseISOInstant(s) }

// FormatISODuration formats d in ISO-8601 duration notation (e.g. "PT5M").
func FormatISODuration(d time.Duration) string { return timeutil.FormatISODuration(d) }

// Storable reports whether text contains no U+0000 code point.
func Storable(text string) bool { return storedtext.Storable(text) }

// CleanText replaces every U+0000 in text with U+FFFD.
func CleanText(text string) string { return storedtext.Clean(text) }

// IsBlank reports whether s is empty or whitespace-only.
func IsBlank(s string) bool { return storedtext.IsBlank(s) }
