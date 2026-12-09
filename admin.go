package bth

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

// DefaultUnservedWorkWindow is the standard heartbeat age window used by operator dashboards.
const DefaultUnservedWorkWindow = time.Minute

const maxCancelReasonLength = 512

// AdminOps exposes operator inspection and mutation operations over a store, plus local runner health and issues when attached to a runner.
type AdminOps interface {
	Counts(ctx context.Context) (map[string]StateCounts, error)
	Queues(ctx context.Context) ([]QueueInfo, error)
	PauseQueue(ctx context.Context, queue string, paused bool) error
	Task(ctx context.Context, id int64) (*TaskView, error)
	TaskByKey(ctx context.Context, key string) (*TaskView, error)
	Tasks(ctx context.Context, state TaskState, queue *string, cursor *string, limit int) (TaskViewPage, error)
	Retry(ctx context.Context, id int64, revision int) (RetryOutcome, error)
	Cancel(ctx context.Context, id int64, revision int, reason string) (CancelOutcome, error)
	CancelByKey(ctx context.Context, key string, reason string) (CancelOutcome, error)
	Delete(ctx context.Context, id int64, revision int) (DeleteOutcome, error)
	Runners(ctx context.Context) ([]RunnerView, error)
	UnservedWork(ctx context.Context, liveWithin time.Duration) ([]UnservedWork, error)
	PurgeStaleRunners(ctx context.Context, staleAfter time.Duration) (int, error)
	Schedules(ctx context.Context, cursor *string, limit int) (ScheduleViewPage, error)
	UpcomingSchedules(ctx context.Context, limit int) ([]ScheduleView, error)
	PauseSchedule(ctx context.Context, id string, revision int64, paused bool) (ScheduleOutcome, error)
	TriggerSchedule(ctx context.Context, id string, revision int64) (ScheduleOutcome, error)
	DeleteSchedule(ctx context.Context, id string, revision int64) (ScheduleOutcome, error)
	Health() *RunnerHealth
	Issues() []Issue
	QueueNames(ctx context.Context) (map[int]string, error)
	TypeNames(ctx context.Context) (map[int]string, error)
}

type defaultAdminOps struct {
	store  spi.FullStore
	names  *names
	clock  Clock
	health func() RunnerHealth
	issues func() []Issue
}

func newDefaultAdminOps(
	store spi.FullStore,
	nm *names,
	clock Clock,
	health func() RunnerHealth,
	issues func() []Issue,
) *defaultAdminOps {
	return &defaultAdminOps{
		store:  store,
		names:  nm,
		clock:  clock,
		health: health,
		issues: issues,
	}
}

func (a *defaultAdminOps) Counts(ctx context.Context) (map[string]StateCounts, error) {
	raw, err := a.store.Counts(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]StateCounts, len(raw))
	for id, counts := range raw {
		name, err := a.names.queueName(ctx, id)
		if err != nil {
			return nil, err
		}
		out[name] = counts
	}
	return out, nil
}

func (a *defaultAdminOps) Queues(ctx context.Context) ([]QueueInfo, error) {
	return a.store.Queues(ctx)
}

func (a *defaultAdminOps) PauseQueue(ctx context.Context, queue string, paused bool) error {
	id, err := a.adminQueueID(ctx, queue)
	if err != nil {
		return err
	}
	return a.store.PauseQueue(ctx, id, paused)
}

func (a *defaultAdminOps) adminQueueID(ctx context.Context, queue string) (int, error) {
	if storedtext.IsBlank(queue) {
		return 0, btherr.Validation("queue is required")
	}
	id, ok, err := a.names.knownQueueID(ctx, queue)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, btherr.Validation("unknown queue: " + queue)
	}
	return id, nil
}

func (a *defaultAdminOps) Task(ctx context.Context, id int64) (*TaskView, error) {
	rec, err := a.store.Task(ctx, id)
	if err != nil || rec == nil {
		return nil, err
	}
	v, err := a.names.view(ctx, *rec)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func (a *defaultAdminOps) TaskByKey(ctx context.Context, key string) (*TaskView, error) {
	if err := requireLookupKey(key); err != nil {
		return nil, err
	}
	rec, err := a.store.TaskByKey(ctx, key)
	if err != nil || rec == nil {
		return nil, err
	}
	v, err := a.names.view(ctx, *rec)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func (a *defaultAdminOps) Tasks(ctx context.Context, state TaskState, queue *string, cursor *string, limit int) (TaskViewPage, error) {
	if err := requireListedState(state); err != nil {
		return TaskViewPage{}, err
	}
	var queueID *int
	if queue != nil {
		id, err := a.adminQueueID(ctx, *queue)
		if err != nil {
			return TaskViewPage{}, err
		}
		queueID = &id
	}
	page, err := a.store.Tasks(ctx, state, queueID, cursor, limit)
	if err != nil {
		return TaskViewPage{}, err
	}
	items := make([]TaskView, 0, len(page.Items))
	for _, rec := range page.Items {
		v, err := a.names.view(ctx, rec)
		if err != nil {
			return TaskViewPage{}, err
		}
		items = append(items, v)
	}
	return TaskViewPage{Items: items, Next: page.Next}, nil
}

func (a *defaultAdminOps) Retry(ctx context.Context, id int64, revision int) (RetryOutcome, error) {
	return a.store.Retry(ctx, id, revision)
}

func (a *defaultAdminOps) Cancel(ctx context.Context, id int64, revision int, reason string) (CancelOutcome, error) {
	if storedtext.UTF16Len(reason) > maxCancelReasonLength {
		return 0, btherr.Validationf("reason longer than %d characters", maxCancelReasonLength)
	}
	if err := storedtext.Require("reason", reason); err != nil {
		return 0, err
	}
	rec, err := a.readableTask(ctx, id)
	if err != nil {
		return 0, err
	}
	pause := pauseEffect(rec)
	resolved := reason
	if storedtext.IsBlank(resolved) {
		resolved = "cancelled by operator"
	}
	return a.store.Cancel(ctx, id, revision, &resolved, pause)
}

func (a *defaultAdminOps) CancelByKey(ctx context.Context, key string, reason string) (CancelOutcome, error) {
	if err := requireLookupKey(key); err != nil {
		return 0, err
	}
	holder, err := a.store.TaskByKey(ctx, key)
	if err != nil {
		return 0, err
	}
	if holder == nil {
		return CancelNotFound, nil
	}
	if holder.State.IsTerminal() {
		return CancelFinished, nil
	}
	return a.Cancel(ctx, holder.ID, holder.Revision, reason)
}

func (a *defaultAdminOps) Delete(ctx context.Context, id int64, revision int) (DeleteOutcome, error) {
	rec, err := a.readableTask(ctx, id)
	if err != nil {
		return 0, err
	}
	pause := pauseEffect(rec)
	return a.store.Delete(ctx, id, revision, pause)
}

// readableTask fetches a task for attaching a fixed-delay pause effect, ignoring UnreadableTaskError
// so operators can still cancel or delete a corrupt task record.
func (a *defaultAdminOps) readableTask(ctx context.Context, id int64) (*spi.TaskRecord, error) {
	rec, err := a.store.Task(ctx, id)
	if err != nil {
		if _, ok := errors.AsType[*UnreadableTaskError](err); ok {
			return nil, nil
		}
		return nil, err
	}
	return rec, nil
}

func (a *defaultAdminOps) Runners(ctx context.Context) ([]RunnerView, error) {
	records, err := a.store.Runners(ctx)
	if err != nil {
		return nil, err
	}
	views := make([]RunnerView, 0, len(records))
	for _, r := range records {
		qSet := make(map[string]struct{}, len(r.QueueIDs))
		for id := range r.QueueIDs {
			qn, err := a.names.queueName(ctx, id)
			if err != nil {
				return nil, err
			}
			qSet[qn] = struct{}{}
		}
		tSet := make(map[string]struct{}, len(r.TypeIDs))
		for id := range r.TypeIDs {
			tn, err := a.names.typeName(ctx, id)
			if err != nil {
				return nil, err
			}
			tSet[tn] = struct{}{}
		}
		views = append(views, RunnerView{
			ID:         r.ID,
			Label:      r.Label,
			StartedAt:  r.StartedAt,
			LastSeenAt: r.LastSeenAt,
			Running:    r.Running,
			Accepting:  r.Accepting,
			Queues:     sortedStrings(qSet),
			Types:      sortedStrings(tSet),
		})
	}
	return views, nil
}

func (a *defaultAdminOps) UnservedWork(ctx context.Context, liveWithin time.Duration) ([]UnservedWork, error) {
	if liveWithin < 0 || !timeutil.FitsDuration(liveWithin) {
		return nil, btherr.Validationf("liveWithin must be non-negative and at most %s", timeutil.FormatISODuration(MaxTimeFromNow))
	}
	cutoff := a.clock.Now().UTC().Add(-liveWithin)
	allRunners, err := a.store.Runners(ctx)
	if err != nil {
		return nil, err
	}
	live := make([]spi.RunnerRecord, 0, len(allRunners))
	for _, r := range allRunners {
		if r.Accepting && !r.LastSeenAt.Before(cutoff) {
			live = append(live, r)
		}
	}
	allQueues, err := a.store.Queues(ctx)
	if err != nil {
		return nil, err
	}
	paused := make(map[int]struct{})
	for _, q := range allQueues {
		if q.Paused {
			paused[q.ID] = struct{}{}
		}
	}
	byType, err := a.store.QueuedByType(ctx)
	if err != nil {
		return nil, err
	}
	var result []UnservedWork
	for queueID, typeCounts := range byType {
		var waiting int64
		for _, count := range typeCounts {
			waiting += count
		}
		if waiting == 0 {
			continue
		}
		if _, isPaused := paused[queueID]; isPaused {
			continue
		}
		qName, err := a.names.queueName(ctx, queueID)
		if err != nil {
			return nil, err
		}
		var serving []spi.RunnerRecord
		for _, r := range live {
			if _, ok := r.QueueIDs[queueID]; ok {
				serving = append(serving, r)
			}
		}
		if len(serving) == 0 {
			result = append(result, UnservedWork{Queue: qName, Waiting: waiting})
			continue
		}
		coveredTypes := make(map[int]struct{})
		for _, r := range serving {
			for tid := range r.TypeIDs {
				coveredTypes[tid] = struct{}{}
			}
		}
		for typeID, count := range typeCounts {
			if _, ok := coveredTypes[typeID]; !ok {
				tName, err := a.names.typeName(ctx, typeID)
				if err != nil {
					return nil, err
				}
				result = append(result, UnservedWork{Queue: qName, Type: &tName, Waiting: count})
			}
		}
	}
	slices.SortFunc(result, func(x, y UnservedWork) int {
		if c := strings.Compare(x.Queue, y.Queue); c != 0 {
			return c
		}
		if x.Type == nil && y.Type == nil {
			return 0
		}
		if x.Type == nil {
			return -1
		}
		if y.Type == nil {
			return 1
		}
		return strings.Compare(*x.Type, *y.Type)
	})
	return result, nil
}

func (a *defaultAdminOps) PurgeStaleRunners(ctx context.Context, staleAfter time.Duration) (int, error) {
	if staleAfter <= 0 || !timeutil.FitsDuration(staleAfter) {
		return 0, btherr.Validationf("staleAfter must be positive and at most %s", timeutil.FormatISODuration(MaxTimeFromNow))
	}
	return a.store.PurgeRunners(ctx, staleAfter)
}

func (a *defaultAdminOps) Schedules(ctx context.Context, cursor *string, limit int) (ScheduleViewPage, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return ScheduleViewPage{}, err
	}
	fetchLimit := limit
	if fetchLimit < math.MaxInt {
		fetchLimit++
	}
	entries, err := a.store.Schedules(ctx, cursor, fetchLimit)
	if err != nil {
		return ScheduleViewPage{}, err
	}
	hasMore := len(entries) > limit
	page := entries
	if hasMore {
		page = entries[:limit]
	}
	items := make([]ScheduleView, 0, len(page))
	for _, entry := range page {
		sv, err := a.scheduleView(ctx, entry)
		if err != nil {
			return ScheduleViewPage{}, err
		}
		items = append(items, sv)
	}
	var next *string
	if hasMore && len(page) > 0 {
		id := page[len(page)-1].Definition.ScheduleID
		next = &id
	}
	return ScheduleViewPage{Items: items, Next: next}, nil
}

func (a *defaultAdminOps) UpcomingSchedules(ctx context.Context, limit int) ([]ScheduleView, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	entries, err := a.store.UpcomingSchedules(ctx, limit)
	if err != nil {
		return nil, err
	}
	items := make([]ScheduleView, 0, len(entries))
	for _, entry := range entries {
		sv, err := a.scheduleView(ctx, entry)
		if err != nil {
			return nil, err
		}
		items = append(items, sv)
	}
	return items, nil
}

func (a *defaultAdminOps) scheduleView(ctx context.Context, entry spi.ScheduleEntry) (ScheduleView, error) {
	d := entry.Definition
	tName, err := a.names.typeName(ctx, d.TypeID)
	if err != nil {
		return ScheduleView{}, err
	}
	qName, err := a.names.queueName(ctx, d.QueueID)
	if err != nil {
		return ScheduleView{}, err
	}
	ov := OverlapAllow
	if d.OverlapSkip {
		ov = OverlapSkip
	}
	return ScheduleView{
		ID:          d.ScheduleID,
		Revision:    d.Revision,
		TypeName:    tName,
		Queue:       qName,
		Account:     cloneStrPtr(d.Account),
		Cron:        cloneStrPtr(d.Cron),
		Zone:        cloneStrPtr(d.Zone),
		Misfire:     misfireFromStored(d.Misfire, d.CatchUpMaxFires),
		FixedDelay:  cloneDurPtr(d.FixedDelay),
		Overlap:     ov,
		Paused:      d.Paused,
		NextFireAt:  entry.NextFireAt,
		MaxAttempts: d.MaxAttempts,
		MaxRunTime:  cloneDurPtr(d.MaxRunTime),
	}, nil
}

func (a *defaultAdminOps) PauseSchedule(ctx context.Context, id string, revision int64, paused bool) (ScheduleOutcome, error) {
	if err := requirePresentText("schedule id", id); err != nil {
		return 0, err
	}
	if paused {
		return a.store.PauseSchedule(ctx, id, &revision)
	}
	entry, err := a.store.Schedule(ctx, id)
	if err != nil {
		return 0, err
	}
	var nextFire *time.Time
	if entry != nil && entry.Definition.IsFixedDelay() {
		t := a.clock.Now().UTC().Add(*entry.Definition.FixedDelay)
		nextFire = &t
	}
	return a.store.ResumeSchedule(ctx, id, &revision, nextFire)
}

func (a *defaultAdminOps) TriggerSchedule(ctx context.Context, id string, revision int64) (ScheduleOutcome, error) {
	if err := requirePresentText("schedule id", id); err != nil {
		return 0, err
	}
	return a.store.TriggerSchedule(ctx, id, &revision, a.clock.Now().UTC())
}

func (a *defaultAdminOps) DeleteSchedule(ctx context.Context, id string, revision int64) (ScheduleOutcome, error) {
	if err := requirePresentText("schedule id", id); err != nil {
		return 0, err
	}
	return a.store.DeleteSchedule(ctx, id, &revision)
}

func (a *defaultAdminOps) Health() *RunnerHealth {
	if a.health == nil {
		return nil
	}
	h := a.health()
	return &h
}

func (a *defaultAdminOps) Issues() []Issue {
	if a.issues == nil {
		return []Issue{}
	}
	return a.issues()
}

func (a *defaultAdminOps) QueueNames(ctx context.Context) (map[int]string, error) {
	return a.store.QueueNames(ctx)
}

func (a *defaultAdminOps) TypeNames(ctx context.Context) (map[int]string, error) {
	return a.store.TypeNames(ctx)
}
