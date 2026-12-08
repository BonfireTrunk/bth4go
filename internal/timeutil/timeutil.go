package timeutil

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// MaxTimeFromNow is the furthest instant from now (either direction) and the longest duration
// a store accepts: 36,525 days (100 years).
const MaxTimeFromNow = 36525 * 24 * time.Hour

// MaxRunTime is the longest maxRunTime a task or schedule may declare (~24.8 days, MaxInt32 ms).
const MaxRunTime = time.Duration(math.MaxInt32) * time.Millisecond

// TruncateMillis floors t to whole UTC milliseconds, matching Java Instant.toEpochMilli().
func TruncateMillis(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// TruncateMillisPtr returns a millisecond-truncated copy of t, or nil if t is nil.
func TruncateMillisPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := TruncateMillis(*t)
	return &v
}

// TruncateDurationMillis truncates d toward zero to whole milliseconds.
func TruncateDurationMillis(d time.Duration) time.Duration {
	return time.Duration(d.Milliseconds()) * time.Millisecond
}

// TruncateDurationMillisPtr returns a millisecond-truncated copy of d, or nil if d is nil.
func TruncateDurationMillisPtr(d *time.Duration) *time.Duration {
	if d == nil {
		return nil
	}
	v := TruncateDurationMillis(*d)
	return &v
}

// FitsDuration reports whether d is at most MaxTimeFromNow.
func FitsDuration(d time.Duration) bool {
	return d <= MaxTimeFromNow
}

// FitsInstant reports whether instant is within MaxTimeFromNow of now in either direction.
func FitsInstant(instant, now time.Time) bool {
	diff := instant.Sub(now)
	if diff < 0 {
		// Guard against int64 overflow when instant is far in the past.
		if diff == math.MinInt64 {
			return false
		}
		diff = -diff
	}
	// time.Sub saturates at +/-292y, which is greater than MaxTimeFromNow (100y), so comparing
	// directly handles extreme years safely too.
	return diff <= MaxTimeFromNow
}

// RequireDuration validates that d is at most MaxTimeFromNow.
func RequireDuration(field string, d time.Duration) error {
	if !FitsDuration(d) {
		return btherr.Validationf("%s must be at most %s", field, FormatISODuration(MaxTimeFromNow))
	}
	return nil
}

// RequireInstant validates that instant is within MaxTimeFromNow of now.
func RequireInstant(field string, instant, now time.Time) error {
	if !FitsInstant(instant, now) {
		return btherr.Validationf("%s must be within %s of now", field, FormatISODuration(MaxTimeFromNow))
	}
	return nil
}

// After returns now plus delay, capping any delay longer than MaxTimeFromNow to MaxTimeFromNow.
func After(now time.Time, delay time.Duration) time.Time {
	if delay > MaxTimeFromNow {
		delay = MaxTimeFromNow
	}
	return now.Add(delay)
}

// FormatISODuration formats d in ISO-8601 duration notation matching Java's Duration.toString()
// (for example "PT0S", "PT5M", "PT1H30M", "PT0.5S").
func FormatISODuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}
	neg := d < 0
	if neg {
		d = -d
	}
	totalSec := int64(d / time.Second)
	nanos := int64(d % time.Second)

	hours := totalSec / 3600
	mins := (totalSec % 3600) / 60
	secs := totalSec % 60

	var b strings.Builder
	if neg {
		b.WriteString("-PT")
	} else {
		b.WriteString("PT")
	}
	if hours != 0 {
		b.WriteString(strconv.FormatInt(hours, 10))
		b.WriteByte('H')
	}
	if mins != 0 {
		b.WriteString(strconv.FormatInt(mins, 10))
		b.WriteByte('M')
	}
	if secs != 0 || nanos != 0 || (hours == 0 && mins == 0) {
		b.WriteString(strconv.FormatInt(secs, 10))
		if nanos != 0 {
			frac := fmt.Sprintf("%09d", nanos)
			frac = strings.TrimRight(frac, "0")
			b.WriteByte('.')
			b.WriteString(frac)
		}
		b.WriteByte('S')
	}
	return b.String()
}

// FormatISOInstant formats t in UTC ISO-8601 notation matching Java's Instant.toString()
// (0, 3, 6, or 9 fractional digits).
func FormatISOInstant(t time.Time) string {
	t = t.UTC()
	ns := t.Nanosecond()
	switch {
	case ns == 0:
		return t.Format("2006-01-02T15:04:05Z")
	case ns%1_000_000 == 0:
		return t.Format("2006-01-02T15:04:05.000Z")
	case ns%1_000 == 0:
		return t.Format("2006-01-02T15:04:05.000000Z")
	default:
		return t.Format("2006-01-02T15:04:05.000000000Z")
	}
}

// ParseISOInstant parses an RFC3339 / ISO-8601 instant string into UTC.
func ParseISOInstant(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}
