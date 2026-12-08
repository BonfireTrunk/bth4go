package spi

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

const (
	MisfireCodeSkip        = "SKIP"
	MisfireCodeFireOnceNow = "FIRE_ONCE_NOW"
	MisfireCodeCatchUp     = "CATCH_UP"
)

// StoredSchedule is the persisted form of a recurring schedule definition.
type StoredSchedule struct {
	ScheduleID      string
	TypeID          int
	PayloadVersion  int
	QueueID         int
	Account         *string
	Cron            *string
	Zone            *string
	Misfire         *string
	CatchUpMaxFires int
	FixedDelay      *time.Duration
	OverlapSkip     bool
	EncodedPayload  *string
	MaxAttempts     int
	MaxRunTime      *time.Duration
	Paused          bool
	Revision        int64
}

// Normalize truncates FixedDelay and MaxRunTime to whole milliseconds.
func (s StoredSchedule) Normalize() StoredSchedule {
	out := s.Clone()
	out.FixedDelay = timeutil.TruncateDurationMillisPtr(out.FixedDelay)
	out.MaxRunTime = timeutil.TruncateDurationMillisPtr(out.MaxRunTime)
	return out
}

// Clone returns a deep copy of s.
func (s StoredSchedule) Clone() StoredSchedule {
	out := s
	out.Account = cloneStringPtr(s.Account)
	out.Cron = cloneStringPtr(s.Cron)
	out.Zone = cloneStringPtr(s.Zone)
	out.Misfire = cloneStringPtr(s.Misfire)
	out.FixedDelay = cloneDurationPtr(s.FixedDelay)
	out.EncodedPayload = cloneStringPtr(s.EncodedPayload)
	out.MaxRunTime = cloneDurationPtr(s.MaxRunTime)
	return out
}

// WithRevision returns a copy of s with the given revision.
func (s StoredSchedule) WithRevision(rev int64) StoredSchedule {
	out := s.Clone()
	out.Revision = rev
	return out
}

// WithPaused returns a copy of s with the given paused flag.
func (s StoredSchedule) WithPaused(paused bool) StoredSchedule {
	out := s.Clone()
	out.Paused = paused
	return out
}

// IsFixedDelay reports whether s uses a fixed delay rather than a cron expression.
func (s StoredSchedule) IsFixedDelay() bool {
	return s.FixedDelay != nil
}

// SameTiming reports whether s and other have identical cron, zone, and fixed delay.
func (s StoredSchedule) SameTiming(other StoredSchedule) bool {
	return equalStringPtr(s.Cron, other.Cron) &&
		equalStringPtr(s.Zone, other.Zone) &&
		equalDurationPtr(timeutil.TruncateDurationMillisPtr(s.FixedDelay), timeutil.TruncateDurationMillisPtr(other.FixedDelay))
}

// EqualDefinition compares all definition fields except Paused and Revision (used by PutSchedule).
func (s StoredSchedule) EqualDefinition(other StoredSchedule) bool {
	a := s.Normalize()
	b := other.Normalize()
	return a.ScheduleID == b.ScheduleID &&
		a.TypeID == b.TypeID &&
		a.PayloadVersion == b.PayloadVersion &&
		a.QueueID == b.QueueID &&
		equalStringPtr(a.Account, b.Account) &&
		equalStringPtr(a.Cron, b.Cron) &&
		equalStringPtr(a.Zone, b.Zone) &&
		equalStringPtr(a.Misfire, b.Misfire) &&
		a.CatchUpMaxFires == b.CatchUpMaxFires &&
		equalDurationPtr(a.FixedDelay, b.FixedDelay) &&
		a.OverlapSkip == b.OverlapSkip &&
		equalStringPtr(a.EncodedPayload, b.EncodedPayload) &&
		a.MaxAttempts == b.MaxAttempts &&
		equalDurationPtr(a.MaxRunTime, b.MaxRunTime)
}

func equalStringPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalDurationPtr(a, b *time.Duration) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// DueSchedule is a schedule whose next fire time is due.
type DueSchedule struct {
	ScheduleID string
	FireAt     time.Time
	Definition StoredSchedule
	Triggered  bool
}

// ScheduleEntry pairs a stored schedule definition with its next fire time.
type ScheduleEntry struct {
	Definition StoredSchedule
	NextFireAt time.Time
}

// ScheduleEffect is an atomic schedule update attached to the terminal transition of a fixed-delay occurrence.
type ScheduleEffect struct {
	scheduleID   string
	occurrenceID int64
	nextFireAt   *time.Time
	applied      atomic.Bool
}

// RearmEffect builds a ScheduleEffect that re-arms scheduleID to nextFireAt when occurrenceID finishes.
func RearmEffect(scheduleID string, occurrenceID int64, nextFireAt time.Time) *ScheduleEffect {
	t := nextFireAt.UTC()
	return &ScheduleEffect{
		scheduleID:   scheduleID,
		occurrenceID: occurrenceID,
		nextFireAt:   &t,
	}
}

// PauseEffect builds a ScheduleEffect that pauses scheduleID when occurrenceID ends DEAD or CANCELLED.
func PauseEffect(scheduleID string, occurrenceID int64) *ScheduleEffect {
	return &ScheduleEffect{
		scheduleID:   scheduleID,
		occurrenceID: occurrenceID,
	}
}

// ScheduleID returns the target schedule ID.
func (e *ScheduleEffect) ScheduleID() string { return e.scheduleID }

// OccurrenceID returns the task ID that must still be recorded as in-flight for the effect to apply.
func (e *ScheduleEffect) OccurrenceID() int64 { return e.occurrenceID }

// NextFireAt returns the re-arm time, or nil when this effect pauses the schedule.
func (e *ScheduleEffect) NextFireAt() *time.Time {
	if e.nextFireAt == nil {
		return nil
	}
	t := *e.nextFireAt
	return &t
}

// IsPause reports whether this effect pauses the schedule rather than re-arming it.
func (e *ScheduleEffect) IsPause() bool { return e.nextFireAt == nil }

// IsApplied reports whether the store applied this effect.
func (e *ScheduleEffect) IsApplied() bool { return e.applied.Load() }

// MarkApplied records that the store applied this effect.
func (e *ScheduleEffect) MarkApplied() { e.applied.Store(true) }

// String formats the effect for diagnostics.
func (e *ScheduleEffect) String() string {
	if e.IsPause() {
		return fmt.Sprintf("ScheduleEffect[%s, occurrence %d, pause]", e.scheduleID, e.occurrenceID)
	}
	return fmt.Sprintf("ScheduleEffect[%s, occurrence %d, next %s]", e.scheduleID, e.occurrenceID, e.nextFireAt.Format(time.RFC3339Nano))
}
