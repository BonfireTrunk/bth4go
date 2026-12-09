package bth

import (
	"fmt"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/cron"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

// MinFixedDelay is the shortest allowed fixed-delay interval for a recurring schedule.
const MinFixedDelay = time.Second

// Overlap specifies what happens when a schedule fires while its previous occurrence has not finished.
type Overlap int

const (
	// OverlapAllow creates the new occurrence even if a previous one is still open.
	OverlapAllow Overlap = iota + 1
	// OverlapSkip skips the fire and records a schedule-overlap issue if a previous occurrence is open.
	OverlapSkip
)

// String returns the canonical uppercase overlap name.
func (o Overlap) String() string {
	switch o {
	case OverlapAllow:
		return "ALLOW"
	case OverlapSkip:
		return "SKIP"
	default:
		return fmt.Sprintf("Overlap(%d)", int(o))
	}
}

// MisfireKind classifies how missed cron fire times are handled.
type MisfireKind int

const (
	MisfireKindFireOnceNow MisfireKind = iota
	MisfireKindSkip
	MisfireKindCatchUp
)

// Misfire describes the misfire policy for a cron schedule.
type Misfire struct {
	Kind     MisfireKind
	MaxFires int
}

// MisfireFireOnceNow creates a single occurrence now when fires were missed (the default).
func MisfireFireOnceNow() Misfire { return Misfire{Kind: MisfireKindFireOnceNow} }

// MisfireSkip drops missed fires and resumes from the next fire after now.
func MisfireSkip() Misfire { return Misfire{Kind: MisfireKindSkip} }

// MisfireCatchUp creates up to maxFires missed occurrences (must be >= 1).
func MisfireCatchUp(maxFires int) (Misfire, error) {
	if maxFires < 1 {
		return Misfire{}, btherr.Validation("catchUp maxFires must be at least 1")
	}
	return Misfire{Kind: MisfireKindCatchUp, MaxFires: maxFires}, nil
}

// MustMisfireCatchUp calls MisfireCatchUp and panics on invalid maxFires.
func MustMisfireCatchUp(maxFires int) Misfire {
	m, err := MisfireCatchUp(maxFires)
	if err != nil {
		panic(err)
	}
	return m
}

// Code returns the persisted misfire code string ("SKIP", "FIRE_ONCE_NOW", or "CATCH_UP").
func (m Misfire) Code() string {
	switch m.Kind {
	case MisfireKindSkip:
		return spi.MisfireCodeSkip
	case MisfireKindCatchUp:
		return spi.MisfireCodeCatchUp
	default:
		return spi.MisfireCodeFireOnceNow
	}
}

func misfireFromStored(code *string, catchUpMax int) Misfire {
	if code == nil {
		return MisfireFireOnceNow()
	}
	switch *code {
	case spi.MisfireCodeSkip:
		return MisfireSkip()
	case spi.MisfireCodeCatchUp:
		if catchUpMax >= 1 {
			return Misfire{Kind: MisfireKindCatchUp, MaxFires: catchUpMax}
		}
		return MisfireFireOnceNow()
	default:
		return MisfireFireOnceNow()
	}
}

// ScheduleDefinition defines a cron or fixed-delay recurring task.
type ScheduleDefinition struct {
	id          string
	taskType    AnyTaskType
	payload     any
	cron        *string
	fixedDelay  *time.Duration
	zone        *time.Location
	zoneID      *string
	misfire     Misfire
	overlap     Overlap
	queue       *string
	account     *string
	maxAttempts *int
	maxRunTime  *time.Duration
}

// NewCronSchedule builds a cron-based ScheduleDefinition (overlap must be OverlapAllow or OverlapSkip).
func NewCronSchedule[T any](id string, taskType TaskType[T], payload T, cronExpr string, overlap Overlap) (*ScheduleDefinition, error) {
	var exprPtr *string
	if !storedtext.IsBlank(cronExpr) {
		exprPtr = &cronExpr
	}
	d := &ScheduleDefinition{
		id:       id,
		taskType: taskType,
		payload:  payload,
		cron:     exprPtr,
		misfire:  MisfireFireOnceNow(),
		overlap:  overlap,
	}
	if err := d.validate(); err != nil {
		return nil, err
	}
	return d, nil
}

// NewVoidCronSchedule builds a cron-based ScheduleDefinition for a payload-free task type.
func NewVoidCronSchedule(id string, taskType TaskType[Void], cronExpr string, overlap Overlap) (*ScheduleDefinition, error) {
	return NewCronSchedule(id, taskType, Void{}, cronExpr, overlap)
}

// NewFixedDelaySchedule builds a fixed-delay ScheduleDefinition firing delay after each occurrence succeeds.
func NewFixedDelaySchedule[T any](id string, taskType TaskType[T], payload T, delay time.Duration) (*ScheduleDefinition, error) {
	d := &ScheduleDefinition{
		id:         id,
		taskType:   taskType,
		payload:    payload,
		fixedDelay: &delay,
		misfire:    MisfireFireOnceNow(),
		overlap:    OverlapAllow,
	}
	if err := d.validate(); err != nil {
		return nil, err
	}
	return d, nil
}

// NewVoidFixedDelaySchedule builds a fixed-delay ScheduleDefinition for a payload-free task type.
func NewVoidFixedDelaySchedule(id string, taskType TaskType[Void], delay time.Duration) (*ScheduleDefinition, error) {
	return NewFixedDelaySchedule(id, taskType, Void{}, delay)
}

func (d *ScheduleDefinition) validate() error {
	if storedtext.IsBlank(d.id) || storedtext.UTF16Len(d.id) > 128 {
		return btherr.Validation("schedule id must be 1 to 128 characters")
	}
	if err := storedtext.Require("schedule id", d.id); err != nil {
		return err
	}
	if err := RequireAccount(d.account); err != nil {
		return err
	}
	if d.taskType == nil || d.taskType.Name() == "" {
		return btherr.Validation("type is required")
	}
	hasCron := d.cron != nil && !storedtext.IsBlank(*d.cron)
	hasFixed := d.fixedDelay != nil
	if hasCron == hasFixed {
		return btherr.Validation("exactly one of cron and fixedDelay is required")
	}
	if hasCron {
		if err := storedtext.Require("cron", *d.cron); err != nil {
			return err
		}
	}
	if hasFixed {
		if *d.fixedDelay < MinFixedDelay {
			return btherr.Validationf("fixedDelay must be at least %s", timeutil.FormatISODuration(MinFixedDelay))
		}
		if err := timeutil.RequireDuration("fixedDelay", *d.fixedDelay); err != nil {
			return err
		}
	}
	if d.maxAttempts != nil && (*d.maxAttempts < 1 || *d.maxAttempts > MaxAttempts) {
		return btherr.Validationf("maxAttempts must be between 1 and %d", MaxAttempts)
	}
	if err := RequireMaxRunTime(d.maxRunTime); err != nil {
		return err
	}
	if d.overlap != OverlapAllow && d.overlap != OverlapSkip {
		if !hasFixed {
			return btherr.Validation("a cron schedule needs an overlap rule: OverlapAllow or OverlapSkip")
		}
		d.overlap = OverlapAllow
	}
	return nil
}

// ID returns the schedule identifier.
func (d *ScheduleDefinition) ID() string { return d.id }

// Type returns the task type.
func (d *ScheduleDefinition) Type() AnyTaskType { return d.taskType }

// Payload returns the payload value.
func (d *ScheduleDefinition) Payload() any { return d.payload }

// Cron returns the cron expression, or nil for fixed-delay schedules.
func (d *ScheduleDefinition) Cron() *string { return cloneStrPtr(d.cron) }

// FixedDelay returns the fixed delay, or nil for cron schedules.
func (d *ScheduleDefinition) FixedDelay() *time.Duration { return cloneDurPtr(d.fixedDelay) }

// IsFixedDelay reports whether this schedule uses fixed delay.
func (d *ScheduleDefinition) IsFixedDelay() bool { return d.fixedDelay != nil }

// Zone returns the IANA or fixed-offset location for cron evaluation, or nil (UTC).
func (d *ScheduleDefinition) Zone() *time.Location { return d.zone }

// ZoneName returns the portable zone identifier string when explicitly set, or nil (UTC).
func (d *ScheduleDefinition) ZoneName() *string {
	if d.zoneID != nil {
		return cloneStrPtr(d.zoneID)
	}
	if d.zone == nil {
		return nil
	}
	s := d.zone.String()
	return &s
}

// Misfire returns the misfire policy.
func (d *ScheduleDefinition) Misfire() Misfire { return d.misfire }

// Overlap returns the overlap policy.
func (d *ScheduleDefinition) Overlap() Overlap { return d.overlap }

// Queue returns the target queue name, or nil for the default queue.
func (d *ScheduleDefinition) Queue() *string { return cloneStrPtr(d.queue) }

// Account returns the optional account label.
func (d *ScheduleDefinition) Account() *string { return cloneStrPtr(d.account) }

// MaxAttempts returns the per-occurrence maxAttempts, or nil for client default.
func (d *ScheduleDefinition) MaxAttempts() *int { return cloneIntPtr(d.maxAttempts) }

// MaxRunTime returns the per-occurrence maxRunTime, or nil for runner default.
func (d *ScheduleDefinition) MaxRunTime() *time.Duration { return cloneDurPtr(d.maxRunTime) }

// WithQueue returns a copy of d targeting queue.
func (d *ScheduleDefinition) WithQueue(queue string) *ScheduleDefinition {
	cp := *d
	cp.queue = &queue
	return &cp
}

// WithAccount returns a copy of d with the given account label.
func (d *ScheduleDefinition) WithAccount(account string) (*ScheduleDefinition, error) {
	if err := RequireAccount(&account); err != nil {
		return nil, err
	}
	cp := *d
	cp.account = &account
	return &cp, nil
}

// WithMaxAttempts returns a copy of d with the given maxAttempts.
func (d *ScheduleDefinition) WithMaxAttempts(n int) (*ScheduleDefinition, error) {
	if n < 1 || n > MaxAttempts {
		return nil, btherr.Validationf("maxAttempts must be between 1 and %d", MaxAttempts)
	}
	cp := *d
	cp.maxAttempts = &n
	return &cp, nil
}

// WithMaxRunTime returns a copy of d with the given maxRunTime.
func (d *ScheduleDefinition) WithMaxRunTime(rt time.Duration) (*ScheduleDefinition, error) {
	if err := RequireMaxRunTime(&rt); err != nil {
		return nil, err
	}
	cp := *d
	cp.maxRunTime = &rt
	return &cp, nil
}

// WithZone returns a copy of d evaluated in loc (ignored for fixed-delay schedules).
// PutSchedule rejects non-portable locations such as time.Local or arbitrary FixedZone names.
func (d *ScheduleDefinition) WithZone(loc *time.Location) *ScheduleDefinition {
	cp := *d
	cp.zone = loc
	cp.zoneID = nil
	if loc != nil {
		if id, err := cron.CanonicalZoneID(loc); err == nil && id != "" {
			cp.zoneID = &id
		}
	}
	return &cp
}

// WithZoneName returns a copy of d evaluated in the given IANA zone or ISO offset
// (for example "Asia/Kolkata", "UTC", "Z", "+05:30").
func (d *ScheduleDefinition) WithZoneName(zoneID string) (*ScheduleDefinition, error) {
	loc, canonical, err := cron.ParseZone(zoneID)
	if err != nil {
		return nil, err
	}
	cp := *d
	cp.zone = loc
	cp.zoneID = &canonical
	return &cp, nil
}

// WithMisfire returns a copy of d with the given misfire policy.
func (d *ScheduleDefinition) WithMisfire(m Misfire) *ScheduleDefinition {
	cp := *d
	cp.misfire = m
	return &cp
}

// WithOverlap returns a copy of d with the given overlap policy.
func (d *ScheduleDefinition) WithOverlap(o Overlap) (*ScheduleDefinition, error) {
	if o != OverlapAllow && o != OverlapSkip {
		return nil, btherr.Validation("overlap must be OverlapAllow or OverlapSkip")
	}
	cp := *d
	cp.overlap = o
	return &cp, nil
}
