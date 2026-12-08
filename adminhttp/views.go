package adminhttp

import (
	"slices"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

type stepResultJSON struct {
	At     string  `json:"at"`
	Result *string `json:"result"`
}

type failureJSON struct {
	Attempt int     `json:"attempt"`
	At      *string `json:"at"`
	Type    *string `json:"type"`
	Message *string `json:"message"`
	Stack   *string `json:"stack"`
}

type taskViewJSON struct {
	ID                string                    `json:"id"`
	Revision          string                    `json:"revision"`
	State             string                    `json:"state"`
	Queue             string                    `json:"queue"`
	Type              string                    `json:"type"`
	PayloadVersion    int                       `json:"payloadVersion"`
	Attempts          int                       `json:"attempts"`
	MaxAttempts       int                       `json:"maxAttempts"`
	CreatedAt         *string                   `json:"createdAt"`
	DueAt             *string                   `json:"dueAt"`
	StateChangedAt    *string                   `json:"stateChangedAt"`
	ClaimedAt         *string                   `json:"claimedAt"`
	LeaseUntil        *string                   `json:"leaseUntil"`
	RunnerID          *int                      `json:"runnerId"`
	Account           *string                   `json:"account"`
	Headers           map[string]string         `json:"headers"`
	UniqueKey         *string                   `json:"uniqueKey"`
	ScheduleID        *string                   `json:"scheduleId"`
	RetryOf           *string                   `json:"retryOf"`
	StartBy           *string                   `json:"startBy"`
	MaxRunTime        *string                   `json:"maxRunTime"`
	CancelRequestedAt *string                   `json:"cancelRequestedAt"`
	CancelReason      *string                   `json:"cancelReason"`
	Progress          *string                   `json:"progress"`
	Steps             map[string]stepResultJSON `json:"steps"`
	Failures          []failureJSON             `json:"failures"`
}

type taskPageJSON struct {
	Items []taskViewJSON `json:"items"`
	Next  *string        `json:"next"`
}

type countsJSON struct {
	Queued    int64 `json:"QUEUED"`
	Scheduled int64 `json:"SCHEDULED"`
	Leased    int64 `json:"LEASED"`
	Succeeded int64 `json:"SUCCEEDED"`
	Dead      int64 `json:"DEAD"`
	Cancelled int64 `json:"CANCELLED"`
	Expired   int64 `json:"EXPIRED"`
}

type queueJSON struct {
	ID     int        `json:"id"`
	Name   string     `json:"name"`
	Paused bool       `json:"paused"`
	Counts countsJSON `json:"counts"`
}

type healthJSON struct {
	Status            string  `json:"status"`
	RunnerID          int     `json:"runnerId"`
	RunningTasks      int     `json:"runningTasks"`
	AbandonedAttempts int     `json:"abandonedAttempts"`
	LastClaimAt       *string `json:"lastClaimAt"`
	LastMaintenanceAt *string `json:"lastMaintenanceAt"`
	LastStoreErrorAt  *string `json:"lastStoreErrorAt"`
	LastStoreError    *string `json:"lastStoreError"`
	IssueCount        int     `json:"issueCount"`
}

type overviewJSON struct {
	Counts  map[string]countsJSON `json:"counts"`
	Totals  countsJSON            `json:"totals"`
	Runners int                   `json:"runners"`
	Issues  int                   `json:"issues"`
	Health  *healthJSON           `json:"health"`
}

type scheduleJSON struct {
	ID              string  `json:"id"`
	Revision        string  `json:"revision"`
	Type            string  `json:"type"`
	Queue           string  `json:"queue"`
	Account         *string `json:"account"`
	Cron            *string `json:"cron"`
	Zone            *string `json:"zone"`
	Misfire         string  `json:"misfire"`
	FixedDelay      *string `json:"fixedDelay"`
	Overlap         string  `json:"overlap"`
	Paused          bool    `json:"paused"`
	NextFireAt      string  `json:"nextFireAt"`
	MaxAttempts     int     `json:"maxAttempts"`
	MaxRunTime      *string `json:"maxRunTime"`
	CatchUpMaxFires *int    `json:"catchUpMaxFires,omitempty"`
}

type schedulePageJSON struct {
	Items []scheduleJSON `json:"items"`
	Next  *string        `json:"next"`
}

type runnerJSON struct {
	ID         int      `json:"id"`
	Label      string   `json:"label"`
	StartedAt  string   `json:"startedAt"`
	LastSeenAt string   `json:"lastSeenAt"`
	Running    int      `json:"running"`
	Accepting  bool     `json:"accepting"`
	Queues     []string `json:"queues"`
	Types      []string `json:"types"`
}

type unservedJSON struct {
	Queue   string  `json:"queue"`
	Type    *string `json:"type"`
	Waiting int64   `json:"waiting"`
}

type issueJSON struct {
	At     string  `json:"at"`
	Kind   string  `json:"kind"`
	Detail string  `json:"detail"`
	TaskID *string `json:"taskId"`
}

func formatInstantPtr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := timeutil.FormatISOInstant(*t)
	return &s
}

func formatDurationPtr(d *time.Duration) *string {
	if d == nil {
		return nil
	}
	s := timeutil.FormatISODuration(*d)
	return &s
}

func formatInt64Ptr(v *int64) *string {
	if v == nil {
		return nil
	}
	s := strconv.FormatInt(*v, 10)
	return &s
}

func toTaskViewJSON(t bth.TaskView) taskViewJSON {
	rawSteps := t.Steps()
	steps := make(map[string]stepResultJSON, len(rawSteps))
	for name, s := range rawSteps {
		steps[name] = stepResultJSON{
			At:     timeutil.FormatISOInstant(s.At),
			Result: s.Result,
		}
	}
	rawFailures := t.Failures()
	failures := make([]failureJSON, 0, len(rawFailures))
	for _, f := range rawFailures {
		failures = append(failures, failureJSON{
			Attempt: f.Attempt,
			At:      formatInstantPtr(f.At),
			Type:    f.Type,
			Message: f.Message,
			Stack:   f.Stack,
		})
	}
	headers := t.Headers()
	if headers == nil {
		headers = map[string]string{}
	}
	return taskViewJSON{
		ID:                strconv.FormatInt(t.ID(), 10),
		Revision:          strconv.Itoa(t.Revision()),
		State:             t.State().String(),
		Queue:             t.Queue(),
		Type:              t.TypeName(),
		PayloadVersion:    t.PayloadVersion(),
		Attempts:          t.Attempts(),
		MaxAttempts:       t.MaxAttempts(),
		CreatedAt:         formatInstantPtr(t.CreatedAt()),
		DueAt:             formatInstantPtr(t.DueAt()),
		StateChangedAt:    formatInstantPtr(t.StateChangedAt()),
		ClaimedAt:         formatInstantPtr(t.ClaimedAt()),
		LeaseUntil:        formatInstantPtr(t.LeaseUntil()),
		RunnerID:          t.RunnerID(),
		Account:           t.Account(),
		Headers:           headers,
		UniqueKey:         t.UniqueKey(),
		ScheduleID:        t.ScheduleID(),
		RetryOf:           formatInt64Ptr(t.RetryOf()),
		StartBy:           formatInstantPtr(t.StartBy()),
		MaxRunTime:        formatDurationPtr(t.MaxRunTime()),
		CancelRequestedAt: formatInstantPtr(t.CancelRequestedAt()),
		CancelReason:      t.CancelReason(),
		Progress:          t.Progress(),
		Steps:             steps,
		Failures:          failures,
	}
}

func toCountsJSON(c bth.StateCounts) countsJSON {
	return countsJSON{
		Queued:    c.Queued,
		Scheduled: c.Scheduled,
		Leased:    c.Leased,
		Succeeded: c.Succeeded,
		Dead:      c.Dead,
		Cancelled: c.Cancelled,
		Expired:   c.Expired,
	}
}

func toQueueJSON(q bth.QueueInfo, c bth.StateCounts) queueJSON {
	return queueJSON{
		ID:     q.ID,
		Name:   q.Name,
		Paused: q.Paused,
		Counts: toCountsJSON(c),
	}
}

func toHealthJSON(h *bth.RunnerHealth) *healthJSON {
	if h == nil {
		return nil
	}
	return &healthJSON{
		Status:            h.Status.String(),
		RunnerID:          h.RunnerID,
		RunningTasks:      h.RunningTasks,
		AbandonedAttempts: h.AbandonedAttempts,
		LastClaimAt:       formatInstantPtr(h.LastClaimAt),
		LastMaintenanceAt: formatInstantPtr(h.LastMaintenanceAt),
		LastStoreErrorAt:  formatInstantPtr(h.LastStoreErrorAt),
		LastStoreError:    h.LastStoreError,
		IssueCount:        h.IssueCount,
	}
}

func toScheduleJSON(s bth.ScheduleView) scheduleJSON {
	view := scheduleJSON{
		ID:          s.ID,
		Revision:    strconv.FormatInt(s.Revision, 10),
		Type:        s.TypeName,
		Queue:       s.Queue,
		Account:     s.Account,
		Cron:        s.Cron,
		Zone:        s.Zone,
		Misfire:     s.Misfire.Code(),
		FixedDelay:  formatDurationPtr(s.FixedDelay),
		Overlap:     s.Overlap.String(),
		Paused:      s.Paused,
		NextFireAt:  timeutil.FormatISOInstant(s.NextFireAt),
		MaxAttempts: s.MaxAttempts,
		MaxRunTime:  formatDurationPtr(s.MaxRunTime),
	}
	if s.Misfire.Kind == bth.MisfireKindCatchUp {
		maxFires := s.Misfire.MaxFires
		view.CatchUpMaxFires = &maxFires
	}
	return view
}

func toRunnerJSON(r bth.RunnerView) runnerJSON {
	queues := make([]string, len(r.Queues))
	copy(queues, r.Queues)
	slices.Sort(queues)
	types := make([]string, len(r.Types))
	copy(types, r.Types)
	slices.Sort(types)
	return runnerJSON{
		ID:         r.ID,
		Label:      r.Label,
		StartedAt:  timeutil.FormatISOInstant(r.StartedAt),
		LastSeenAt: timeutil.FormatISOInstant(r.LastSeenAt),
		Running:    r.Running,
		Accepting:  r.Accepting,
		Queues:     queues,
		Types:      types,
	}
}

func toUnservedJSON(u bth.UnservedWork) unservedJSON {
	return unservedJSON{
		Queue:   u.Queue,
		Type:    u.Type,
		Waiting: u.Waiting,
	}
}

func toIssueJSON(i bth.Issue) issueJSON {
	return issueJSON{
		At:     timeutil.FormatISOInstant(i.At),
		Kind:   i.Kind.Text(),
		Detail: i.Detail,
		TaskID: formatInt64Ptr(i.TaskID),
	}
}
