package adminhttp

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

var _ bth.AdminOps = (*fakeAdminOps)(nil)

type fakeAdminOps struct {
	mu           sync.Mutex
	tasks        map[int64]bth.TaskView
	keyHolders   map[string]int64
	staleKeys    map[string]struct{}
	counts       map[string]bth.StateCounts
	queues       []bth.QueueInfo
	schedules    []bth.ScheduleView
	unserved     []bth.UnservedWork
	runners      []bth.RunnerView
	issues       []bth.Issue
	calls        []string
	taskLookups  int
	health       *bth.RunnerHealth
	failure      error
	queueFailure error
}

func newFakeAdminOps() *fakeAdminOps {
	return &fakeAdminOps{
		tasks:      make(map[int64]bth.TaskView),
		keyHolders: make(map[string]int64),
		staleKeys:  make(map[string]struct{}),
		counts:     make(map[string]bth.StateCounts),
	}
}

func makeFakeTask(id int64, revision int, state bth.TaskState, queue string, encodedPayload *string) bth.TaskView {
	created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	due := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	changed := time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)
	maxRT := 5 * time.Minute
	return bth.NewTaskView(spi.TaskRecord{
		ID:             id,
		Revision:       revision,
		PayloadVersion: 1,
		State:          state,
		Attempts:       1,
		MaxAttempts:    3,
		CreatedAt:      &created,
		DueAt:          &due,
		StateChangedAt: &changed,
		EncodedPayload: encodedPayload,
		MaxRunTime:     &maxRT,
	}, queue, "send-mail")
}

func makeFakeSchedule(id string) bth.ScheduleView {
	fd := time.Hour
	maxRT := 10 * time.Minute
	return bth.ScheduleView{
		ID:          id,
		Revision:    5,
		TypeName:    "send-mail",
		Queue:       "default",
		Misfire:     bth.MisfireSkip(),
		FixedDelay:  &fd,
		Overlap:     bth.OverlapSkip,
		Paused:      false,
		NextFireAt:  time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
		MaxAttempts: 3,
		MaxRunTime:  &maxRT,
	}
}

func (f *fakeAdminOps) Counts(context.Context) (map[string]bth.StateCounts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.counts), nil
}

func (f *fakeAdminOps) Queues(context.Context) ([]bth.QueueInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.queues), nil
}

func (f *fakeAdminOps) PauseQueue(_ context.Context, queue string, paused bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.queueFailure != nil {
		return f.queueFailure
	}
	f.calls = append(f.calls, fmt.Sprintf("pauseQueue %s %t", queue, paused))
	return nil
}

func (f *fakeAdminOps) Task(_ context.Context, id int64) (*bth.TaskView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.taskLookups++
	if f.failure != nil {
		return nil, f.failure
	}
	t, ok := f.tasks[id]
	if !ok {
		return nil, nil
	}
	return &t, nil
}

func (f *fakeAdminOps) TaskByKey(_ context.Context, key string) (*bth.TaskView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failure != nil {
		return nil, f.failure
	}
	id, ok := f.keyHolders[key]
	if !ok {
		return nil, nil
	}
	t, ok := f.tasks[id]
	if !ok {
		return nil, nil
	}
	return &t, nil
}

func (f *fakeAdminOps) CancelByKey(_ context.Context, key string, reason string) (bth.CancelOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("cancelByKey %s %s", key, reason))
	if f.failure != nil {
		return 0, f.failure
	}
	id, ok := f.keyHolders[key]
	if !ok {
		return bth.CancelNotFound, nil
	}
	t, ok := f.tasks[id]
	if !ok {
		return bth.CancelNotFound, nil
	}
	if t.State().IsTerminal() {
		return bth.CancelFinished, nil
	}
	if _, stale := f.staleKeys[key]; stale {
		return bth.CancelStale, nil
	}
	return bth.CancelRequested, nil
}

func (f *fakeAdminOps) Tasks(_ context.Context, state bth.TaskState, queue *string, cursor *string, limit int) (bth.TaskViewPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.queueFailure != nil {
		return bth.TaskViewPage{}, f.queueFailure
	}
	qStr := "null"
	if queue != nil {
		if strings.TrimSpace(*queue) == "" {
			return bth.TaskViewPage{}, btherr.Validation("queue is required")
		}
		qStr = *queue
	}
	cStr := "null"
	var afterID int64
	if cursor != nil {
		cStr = *cursor
		var err error
		afterID, err = strconv.ParseInt(*cursor, 10, 64)
		if err != nil {
			return bth.TaskViewPage{}, btherr.Validation("malformed cursor")
		}
	}
	f.calls = append(f.calls, fmt.Sprintf("tasks %s %s cursor=%s %d", state.String(), qStr, cStr, limit))

	ids := make([]int64, 0, len(f.tasks))
	for id := range f.tasks {
		if id > afterID {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	var out []bth.TaskView
	for _, id := range ids {
		t := f.tasks[id]
		if t.State() == state && (queue == nil || t.Queue() == *queue) && len(out) < limit {
			out = append(out, t)
		}
	}
	var next *string
	if len(out) == limit && len(out) > 0 {
		s := strconv.FormatInt(out[len(out)-1].ID(), 10)
		next = &s
	}
	return bth.TaskViewPage{Items: out, Next: next}, nil
}

func (f *fakeAdminOps) Retry(_ context.Context, id int64, revision int) (bth.RetryOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("retry %d %d", id, revision))
	t, ok := f.tasks[id]
	if !ok {
		return bth.RetryNotFound, nil
	}
	if t.Revision() != revision {
		return bth.RetryStale, nil
	}
	if t.State() != bth.StateDead && t.State() != bth.StateCancelled && t.State() != bth.StateExpired {
		return bth.RetryNotRetryable, nil
	}
	return bth.RetryRetried, nil
}

func (f *fakeAdminOps) Cancel(_ context.Context, id int64, revision int, reason string) (bth.CancelOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("cancel %d %d %s", id, revision, reason))
	t, ok := f.tasks[id]
	if !ok {
		return bth.CancelNotFound, nil
	}
	if t.Revision() != revision {
		return bth.CancelStale, nil
	}
	if t.State().IsTerminal() {
		return bth.CancelFinished, nil
	}
	return bth.CancelRequested, nil
}

func (f *fakeAdminOps) Delete(_ context.Context, id int64, revision int) (bth.DeleteOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("delete %d %d", id, revision))
	t, ok := f.tasks[id]
	if !ok {
		return bth.DeleteNotFound, nil
	}
	if t.Revision() != revision {
		return bth.DeleteStale, nil
	}
	if t.State() == bth.StateLeased {
		return bth.DeleteLeased, nil
	}
	return bth.DeleteDeleted, nil
}

func (f *fakeAdminOps) Runners(context.Context) ([]bth.RunnerView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.runners), nil
}

func (f *fakeAdminOps) UnservedWork(_ context.Context, liveWithin time.Duration) ([]bth.UnservedWork, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "unservedWork "+timeutil.FormatISODuration(liveWithin))
	return slices.Clone(f.unserved), nil
}

func (f *fakeAdminOps) PurgeStaleRunners(context.Context, time.Duration) (int, error) {
	return 0, nil
}

func (f *fakeAdminOps) Schedules(_ context.Context, cursor *string, limit int) (bth.ScheduleViewPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cStr := "null"
	if cursor != nil {
		cStr = *cursor
	}
	f.calls = append(f.calls, fmt.Sprintf("schedules cursor=%s %d", cStr, limit))
	var behind []bth.ScheduleView
	for _, s := range f.schedules {
		if cursor == nil || spi.CompareScheduleID(s.ID, *cursor) > 0 {
			behind = append(behind, s)
		}
	}
	slices.SortFunc(behind, func(a, b bth.ScheduleView) int {
		return spi.CompareScheduleID(a.ID, b.ID)
	})
	hasMore := len(behind) > limit
	page := behind
	if hasMore {
		page = behind[:limit]
	}
	var next *string
	if hasMore && len(page) > 0 {
		id := page[len(page)-1].ID
		next = &id
	}
	return bth.ScheduleViewPage{Items: page, Next: next}, nil
}

func (f *fakeAdminOps) UpcomingSchedules(_ context.Context, limit int) ([]bth.ScheduleView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("upcomingSchedules %d", limit))
	var active []bth.ScheduleView
	for _, s := range f.schedules {
		if !s.Paused {
			active = append(active, s)
		}
	}
	slices.SortFunc(active, func(a, b bth.ScheduleView) int {
		if c := cmp.Compare(a.NextFireAt.UnixNano(), b.NextFireAt.UnixNano()); c != 0 {
			return c
		}
		return spi.CompareScheduleID(a.ID, b.ID)
	})
	if len(active) > limit {
		active = active[:limit]
	}
	return active, nil
}

func (f *fakeAdminOps) PauseSchedule(_ context.Context, id string, revision int64, paused bool) (bth.ScheduleOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("pauseSchedule %s %d %t", id, revision, paused))
	return f.scheduleOutcomeLocked(id, revision), nil
}

func (f *fakeAdminOps) TriggerSchedule(_ context.Context, id string, revision int64) (bth.ScheduleOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("triggerSchedule %s %d", id, revision))
	return f.scheduleOutcomeLocked(id, revision), nil
}

func (f *fakeAdminOps) DeleteSchedule(_ context.Context, id string, revision int64) (bth.ScheduleOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("deleteSchedule %s %d", id, revision))
	return f.scheduleOutcomeLocked(id, revision), nil
}

func (f *fakeAdminOps) scheduleOutcomeLocked(id string, revision int64) bth.ScheduleOutcome {
	for _, s := range f.schedules {
		if s.ID == id {
			if s.Revision == revision {
				return bth.ScheduleApplied
			}
			return bth.ScheduleStale
		}
	}
	return bth.ScheduleNotFound
}

func (f *fakeAdminOps) Health() *bth.RunnerHealth {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.health == nil {
		return nil
	}
	cp := *f.health
	return &cp
}

func (f *fakeAdminOps) Issues() []bth.Issue {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.issues)
}

func (f *fakeAdminOps) QueueNames(context.Context) (map[int]string, error) {
	return map[int]string{1: "default", 2: "mail"}, nil
}

func (f *fakeAdminOps) TypeNames(context.Context) (map[int]string, error) {
	return map[int]string{1: "send-mail", 2: "export"}, nil
}

func (f *fakeAdminOps) recordedCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}
