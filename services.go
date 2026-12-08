package bth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/cron"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	fixedDelayHeader      = "bth4j.fixed-delay"
	overlapKeyPrefix      = "sched:"
	maxRunTimeCheckCap    = time.Second
	shortestScheduledWait = time.Millisecond
	maxRecurringRounds    = 100
	parkNeverDuration     = 365 * 100 * 24 * time.Hour
	minMisfireThreshold   = time.Minute
	maxCatchUpScan        = 100_000
	brokenScheduleRetry   = time.Hour
)

func isFixedDelayOccurrence(r *spi.TaskRecord) bool {
	if r == nil || r.ScheduleID == nil || r.Headers == nil {
		return false
	}
	_, ok := r.Headers[fixedDelayHeader]
	return ok
}

func rearmEffect(r *spi.TaskRecord, nextFire time.Time) *spi.ScheduleEffect {
	if !isFixedDelayOccurrence(r) {
		return nil
	}
	return spi.RearmEffect(*r.ScheduleID, r.ID, nextFire)
}

func pauseEffect(r *spi.TaskRecord) *spi.ScheduleEffect {
	if !isFixedDelayOccurrence(r) {
		return nil
	}
	return spi.PauseEffect(*r.ScheduleID, r.ID)
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func waitChan(ch <-chan struct{}, timeout time.Duration) bool {
	select {
	case <-ch:
		return true
	default:
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

type taskProcessorService struct {
	executor                Executor
	settings                *executionSettings
	queueIDs                []int
	distinctQueueIDs        []int
	policies                map[int]QueuePolicy
	policed                 bool
	knownTypeIDs            map[int]struct{}
	runnerID                int
	lease                   time.Duration
	renewInterval           time.Duration
	maxRunTimeCheckInterval time.Duration
	defaultMaxRunTime       time.Duration
	idlePollInterval        time.Duration
	claimBatchSize          int
	nanoTime                func() int64
	admission               *admission
	reservations            *queueReservations
	logger                  *slog.Logger

	queueOffset atomic.Int64
	capBlocked  bool
	credits     []int64

	claimOutage   *outageLog
	renewalOutage *outageLog

	claimDone chan struct{}
	renewDone chan struct{}
}

func newTaskProcessorService(
	executor Executor,
	settings *executionSettings,
	queueIDs []int,
	queuePolicies map[int]QueuePolicy,
	knownTypeIDs map[int]struct{},
	runnerID int,
	lease time.Duration,
	defaultMaxRunTime time.Duration,
	idlePollInterval time.Duration,
	claimBatchSize int,
	admission *admission,
	reservations *queueReservations,
	nanoTime func() int64,
	logger *slog.Logger,
) *taskProcessorService {
	if nanoTime == nil {
		nanoTime = monotonicNanos
	}
	if logger == nil {
		logger = slog.Default()
	}
	distinct := make([]int, 0, len(queueIDs))
	seen := make(map[int]struct{}, len(queueIDs))
	for _, q := range queueIDs {
		if _, ok := seen[q]; !ok {
			seen[q] = struct{}{}
			distinct = append(distinct, q)
		}
	}
	policed := false
	for _, p := range queuePolicies {
		if p != DefaultQueuePolicy() {
			policed = true
			break
		}
	}
	renewInterval := max(100*time.Millisecond, lease/3)
	checkInterval := min(maxRunTimeCheckCap, renewInterval)

	return &taskProcessorService{
		executor:                executor,
		settings:                settings,
		queueIDs:                slices.Clone(queueIDs),
		distinctQueueIDs:        distinct,
		policies:                maps.Clone(queuePolicies),
		policed:                 policed,
		knownTypeIDs:            maps.Clone(knownTypeIDs),
		runnerID:                runnerID,
		lease:                   lease,
		renewInterval:           renewInterval,
		maxRunTimeCheckInterval: checkInterval,
		defaultMaxRunTime:       defaultMaxRunTime,
		idlePollInterval:        idlePollInterval,
		claimBatchSize:          claimBatchSize,
		nanoTime:                nanoTime,
		admission:               admission,
		reservations:            reservations,
		logger:                  logger,
		credits:                 make([]int64, len(distinct)),
		claimOutage:             newOutageLog(logger, "Task processor", nanoTime),
		renewalOutage:           newOutageLog(logger, "Lease renewal", nanoTime),
		claimDone:               make(chan struct{}),
		renewDone:               make(chan struct{}),
	}
}

func (s *taskProcessorService) start(serviceCtx, leaseCtx context.Context) {
	go s.renewLoop(leaseCtx)
	go s.claimLoop(serviceCtx, leaseCtx)
}

func (s *taskProcessorService) claimLoop(serviceCtx, leaseCtx context.Context) {
	defer close(s.claimDone)
	for serviceCtx.Err() == nil {
		wasClaimFailure, err := s.processOnce(serviceCtx, leaseCtx)
		if err != nil {
			if serviceCtx.Err() != nil {
				return
			}
			if wasClaimFailure {
				s.claimOutage.failed(err, "task processor error, waiting before next attempt", "wait", s.idlePollInterval)
			} else {
				s.logger.Error("task processor error, waiting before next attempt", "wait", s.idlePollInterval, "err", err)
			}
			sleepContext(serviceCtx, s.idlePollInterval)
		}
	}
}

func (s *taskProcessorService) processOnce(serviceCtx, leaseCtx context.Context) (bool, error) {
	if s.admission.quiet() {
		sleepContext(serviceCtx, s.idlePollInterval)
		return false, nil
	}
	slots := s.executor.Reserve(serviceCtx, s.claimBatchSize, s.idlePollInterval)
	if slots == 0 || serviceCtx.Err() != nil {
		s.executor.Release(slots)
		return false, nil
	}
	if !s.admission.enterClaim() {
		s.executor.Release(slots)
		sleepContext(serviceCtx, s.idlePollInterval)
		return false, nil
	}
	claimedAny, wasClaimFailure, err := s.claimAndSubmit(serviceCtx, leaseCtx, slots)
	s.admission.exitClaim()
	if err != nil {
		return wasClaimFailure, err
	}
	if !claimedAny {
		if s.policed && s.capBlocked {
			s.reservations.awaitSlot(serviceCtx.Done(), s.idlePollInterval)
		} else {
			sleepContext(serviceCtx, s.idlePollInterval)
		}
	}
	return false, nil
}

func (s *taskProcessorService) claimAndSubmit(serviceCtx, leaseCtx context.Context, slots int) (bool, bool, error) {
	owned := slots
	var tasks []spi.TaskRecord
	handed := 0
	defer func() {
		if owned > 0 {
			s.executor.Release(owned)
			if handed < len(tasks) {
				s.giveBack(leaseCtx, tasks[handed:])
			}
		}
	}()

	s.reservations.drainSignal()
	var err error
	if s.policed {
		tasks, err = s.claimShared(serviceCtx, slots)
	} else {
		tasks, err = s.claimRotated(serviceCtx, slots)
	}
	if err != nil {
		if serviceCtx.Err() != nil && errors.Is(err, serviceCtx.Err()) {
			return false, false, nil
		}
		s.settings.status.storeError(err)
		return false, true, err
	}
	s.claimOutage.succeeded()
	s.settings.status.claimed()

	if len(tasks) > slots {
		tasks = s.withinSlots(leaseCtx, tasks, slots)
	}
	s.executor.Claimed(slots, len(tasks))
	s.executor.Release(slots - len(tasks))
	owned = len(tasks)

	for _, rec := range tasks {
		if err := s.submit(leaseCtx, rec); err != nil {
			return len(tasks) > 0, false, err
		}
		owned--
		handed++
	}
	return len(tasks) > 0, false, nil
}

func (s *taskProcessorService) submit(leaseCtx context.Context, rec spi.TaskRecord) error {
	exec, err := newTaskExecution(leaseCtx, rec, s.settings, s.finished, s.nanoTime)
	if err != nil {
		return err
	}
	s.admission.started(exec)
	policy := s.policyFor(exec.queueID())
	s.reservations.reserve(exec, policy.MaxConcurrent > 0)

	if err := s.executor.ExecuteWithSlot(func(freeSlot func()) {
		exec.run(leaseCtx, freeSlot)
	}); err != nil {
		s.finished(exec)
		s.returnToQueue(leaseCtx, exec, err)
	}
	return nil
}

func (s *taskProcessorService) giveBack(ctx context.Context, tasks []spi.TaskRecord) {
	for _, t := range tasks {
		if _, err := s.settings.store.Unclaim(ctx, t.ID, t.Revision); err != nil {
			s.settings.status.storeError(err)
			s.logger.Error("task could not be returned to its queue; its lease will expire", "task", t.ID, "err", err)
		}
	}
}

func (s *taskProcessorService) claimRotated(ctx context.Context, count int) ([]spi.TaskRecord, error) {
	rotated := s.rotatedQueues()
	seen := make(map[int]struct{}, len(rotated))
	grants := make([]spi.QueueGrant, 0, len(rotated))
	for _, q := range rotated {
		if _, ok := seen[q]; ok {
			continue
		}
		seen[q] = struct{}{}
		grants = append(grants, spi.QueueGrant{QueueID: q, Share: count, Cap: count})
	}
	return s.settings.store.Claim(ctx, spi.ClaimRequest{
		Grants:       grants,
		Count:        count,
		Lease:        s.lease,
		RunnerID:     s.runnerID,
		KnownTypeIDs: s.knownTypeIDs,
	})
}

// claimShared allocates slots across queues using smooth weighted round robin subject to per-queue caps.
func (s *taskProcessorService) claimShared(ctx context.Context, slots int) ([]spi.TaskRecord, error) {
	n := len(s.distinctQueueIDs)
	offset := int((s.queueOffset.Add(1) - 1) % int64(n))
	if offset < 0 {
		offset += n
	}

	order := make([]int, n)
	caps := make([]int, n)
	weights := make([]int, n)
	s.capBlocked = false
	open := false

	for i := range n {
		qID := s.distinctQueueIDs[(offset+i)%n]
		order[i] = qID
		p := s.policyFor(qID)
		capVal := slots
		if p.MaxConcurrent > 0 {
			capVal = max(0, p.MaxConcurrent-s.reservations.running(qID))
		}
		caps[i] = min(capVal, slots)
		weights[i] = p.Weight
		if caps[i] > 0 {
			open = true
		} else {
			s.capBlocked = true
		}
	}
	if !open {
		return nil, nil
	}

	shares := make([]int, n)
	for range slots {
		winner := -1
		var earned int64
		for i := range n {
			if shares[i] >= caps[i] {
				continue
			}
			qi := (offset + i) % n
			s.credits[qi] += int64(weights[i])
			earned += int64(weights[i])
			if winner < 0 || s.credits[qi] > s.credits[(offset+winner)%n] {
				winner = i
			}
		}
		if winner < 0 {
			break
		}
		s.credits[(offset+winner)%n] -= earned
		shares[winner]++
	}

	grants := make([]spi.QueueGrant, n)
	for i := range n {
		grants[i] = spi.QueueGrant{QueueID: order[i], Share: shares[i], Cap: caps[i]}
	}
	claimed, err := s.settings.store.Claim(ctx, spi.ClaimRequest{
		Grants:       grants,
		Count:        slots,
		Lease:        s.lease,
		RunnerID:     s.runnerID,
		KnownTypeIDs: s.knownTypeIDs,
	})
	if err != nil {
		return nil, err
	}
	left := slots - len(claimed)
	if left <= 0 {
		return claimed, nil
	}

	// Offer leftover slots to queues that were open but received a zero share in the weighted pass.
	var skipped []spi.QueueGrant
	for i := range n {
		if shares[i] == 0 && caps[i] > 0 {
			skipped = append(skipped, spi.QueueGrant{
				QueueID: order[i],
				Share:   min(caps[i], left),
				Cap:     caps[i],
			})
		}
	}
	if len(skipped) == 0 {
		return claimed, nil
	}
	more, err := s.settings.store.Claim(ctx, spi.ClaimRequest{
		Grants:       skipped,
		Count:        left,
		Lease:        s.lease,
		RunnerID:     s.runnerID,
		KnownTypeIDs: s.knownTypeIDs,
	})
	if err != nil {
		if len(claimed) == 0 {
			return nil, err
		}
		s.settings.status.storeError(err)
		return claimed, nil
	}
	if len(more) == 0 {
		return claimed, nil
	}
	all := make([]spi.TaskRecord, 0, len(claimed)+len(more))
	all = append(all, claimed...)
	all = append(all, more...)
	return all, nil
}

func (s *taskProcessorService) withinSlots(ctx context.Context, tasks []spi.TaskRecord, slots int) []spi.TaskRecord {
	detail := fmt.Sprintf("store returned %d tasks for a claim of %d", len(tasks), slots)
	s.settings.status.issue(IssueStoreError, detail, nil)
	s.logger.Error("store returned extra tasks, returning extras to queue", "detail", detail)
	s.giveBack(ctx, tasks[slots:])
	return tasks[:slots]
}

func (s *taskProcessorService) returnToQueue(ctx context.Context, exec *taskExecution, cause error) {
	ok, err := s.settings.store.Unclaim(ctx, exec.taskID(), exec.revision())
	if err != nil {
		s.settings.status.storeError(err)
		s.logger.Error("task rejected by executor could not be returned to queue", "task", exec.taskID(), "err", err)
	} else if !ok {
		s.logger.Warn("task rejected by executor had already lost its lease", "task", exec.taskID())
	}
	id := exec.taskID()
	s.settings.status.issue(IssueExecutorRejected, cause.Error(), &id)
	s.logger.Warn("executor rejected task, returned to queue", "task", exec.taskID(), "err", cause)
}

func (s *taskProcessorService) finished(exec *taskExecution) {
	s.admission.finished(exec)
	s.reservations.release(exec)
}

func (s *taskProcessorService) policyFor(queueID int) QueuePolicy {
	if p, ok := s.policies[queueID]; ok {
		return p
	}
	return DefaultQueuePolicy()
}

func (s *taskProcessorService) rotatedQueues() []int {
	n := len(s.queueIDs)
	start := int((s.queueOffset.Add(1) - 1) % int64(n))
	if start < 0 {
		start += n
	}
	out := make([]int, n)
	for i := range n {
		out[i] = s.queueIDs[(start+i)%n]
	}
	return out
}

func (s *taskProcessorService) renewLoop(leaseCtx context.Context) {
	defer close(s.renewDone)
	renewAt := s.nanoTime() + s.renewInterval.Nanoseconds()
	for leaseCtx.Err() == nil {
		wait := untilNextCheck(s.maxRunTimeCheckInterval, renewAt-s.nanoTime())
		if !sleepContext(leaseCtx, wait) {
			return
		}
		if s.nanoTime()-renewAt >= 0 {
			renewAt = s.nanoTime() + s.renewInterval.Nanoseconds()
			s.renewOnce(leaseCtx)
		} else {
			s.cancelOverrunning()
		}
	}
}

func untilNextCheck(checkInterval time.Duration, nanosUntilRenewal int64) time.Duration {
	if nanosUntilRenewal <= 0 {
		return 0
	}
	if nanosUntilRenewal >= checkInterval.Nanoseconds() {
		return checkInterval
	}
	return time.Duration(nanosUntilRenewal)
}

func (s *taskProcessorService) cancelOverrunning() {
	now := s.nanoTime()
	for _, e := range s.admission.snapshot() {
		if !e.isReporting() {
			s.cancelIfOverrunning(e, now)
		}
	}
}

func (s *taskProcessorService) renewOnce(ctx context.Context) {
	attempts := s.admission.snapshot()
	if len(attempts) == 0 {
		return
	}
	now := s.nanoTime()
	executions := make([]*taskExecution, 0, len(attempts))
	for _, e := range attempts {
		if !e.isReporting() {
			s.cancelIfOverrunning(e, now)
			if s.abandonIfStuck(e, now) {
				continue
			}
		}
		if e.lostLease() {
			continue
		}
		executions = append(executions, e)
	}
	if len(executions) == 0 {
		return
	}
	refs := make([]spi.LeaseRef, len(executions))
	for i, e := range executions {
		refs[i] = spi.LeaseRef{ID: e.taskID(), Revision: e.revision()}
	}
	statuses, err := s.settings.store.Renew(ctx, refs, s.lease)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return
		}
		s.settings.status.storeError(err)
		s.renewalOutage.failed(err, "lease renewal failed", "running_tasks", len(refs))
		return
	}
	s.renewalOutage.succeeded()
	lost := 0
	for i := 0; i < len(statuses) && i < len(executions); i++ {
		st := statuses[i]
		exec := executions[i]
		if !st.Owned {
			if exec.isReporting() {
				continue
			}
			lost++
			exec.markLeaseLost()
			id := exec.taskID()
			s.settings.status.issue(IssueLeaseLost, "lease not renewed", &id)
		} else if st.CancelRequested {
			exec.requestCancel("")
		}
	}
	if lost > 0 {
		s.logger.Warn("leases could not be renewed, tasks were taken over", "lost", lost, "total", len(refs))
	}
}

func (s *taskProcessorService) effectiveMaxRunTime(e *taskExecution) time.Duration {
	if mrt := e.maxRunTime(); mrt != nil {
		return *mrt
	}
	return s.defaultMaxRunTime
}

func (s *taskProcessorService) cancelIfOverrunning(e *taskExecution, now int64) {
	started, ok := e.startedNanos()
	if !ok {
		return
	}
	if _, already := e.overrunSinceNanos(); already {
		return
	}
	mrt := s.effectiveMaxRunTime(e)
	if now-started <= mrt.Nanoseconds() {
		return
	}
	e.markOverrun(now)
	if e.isCancelRequested() {
		return
	}
	s.logger.Warn("task exceeded maximum run time, requesting cancellation", "task", e.taskID(), "max_run_time", mrt)
	e.requestCancel("max run time " + timeutil.FormatISODuration(mrt) + " exceeded")
}

func (s *taskProcessorService) abandonIfStuck(e *taskExecution, now int64) bool {
	since, ok := e.overrunSinceNanos()
	if !ok || now-since < s.renewInterval.Nanoseconds() {
		return false
	}
	if s.reservations.abandon(e) {
		detail := fmt.Sprintf(
			"task %d ran past its maximum run time of %s and did not stop; its lease is no longer renewed and its slots stay held until it ends (%d abandoned attempts hold slots)",
			e.taskID(), timeutil.FormatISODuration(s.effectiveMaxRunTime(e)), s.reservations.abandonedCount(),
		)
		id := e.taskID()
		s.settings.status.issue(IssueAttemptAbandoned, detail, &id)
		s.logger.Warn(detail)
	}
	return true
}

func (s *taskProcessorService) waitClaimDone(timeout time.Duration) bool {
	return waitChan(s.claimDone, timeout)
}

func (s *taskProcessorService) waitRenewDone(timeout time.Duration) bool {
	return waitChan(s.renewDone, timeout)
}

func (s *taskProcessorService) isDone() bool {
	select {
	case <-s.claimDone:
	default:
		return false
	}
	select {
	case <-s.renewDone:
		return true
	default:
		return false
	}
}

type scheduledTaskService struct {
	store        spi.MaintenanceStore
	clock        Clock
	status       *runnerStatus
	pollInterval time.Duration
	batchSize    int
	overdueWait  time.Duration
	outage       *outageLog
	logger       *slog.Logger
	done         chan struct{}
}

func newScheduledTaskService(
	store spi.MaintenanceStore,
	clock Clock,
	status *runnerStatus,
	pollInterval time.Duration,
	batchSize int,
	logger *slog.Logger,
) *scheduledTaskService {
	if logger == nil {
		logger = slog.Default()
	}
	return &scheduledTaskService{
		store:        store,
		clock:        clock,
		status:       status,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		overdueWait:  shortestScheduledWait,
		outage:       newOutageLog(logger, "Scheduled task promotion", monotonicNanos),
		logger:       logger,
		done:         make(chan struct{}),
	}
}

func (s *scheduledTaskService) start(ctx context.Context) {
	go s.run(ctx)
}

func (s *scheduledTaskService) run(ctx context.Context) {
	defer close(s.done)
	for ctx.Err() == nil {
		res, err := s.store.Promote(ctx, s.batchSize)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			s.status.storeError(err)
			s.outage.failed(err, "scheduled task promotion error")
			sleepContext(ctx, s.pollInterval)
			continue
		}
		s.outage.succeeded()
		if res.Moved > 0 {
			s.overdueWait = shortestScheduledWait
		}
		if res.Moved == s.batchSize {
			continue
		}
		sleepContext(ctx, s.sleepTime(res.NextDue))
	}
}

func (s *scheduledTaskService) sleepTime(nextDue *time.Time) time.Duration {
	if nextDue == nil {
		s.overdueWait = shortestScheduledWait
		return s.pollInterval
	}
	untilDue := nextDue.Sub(s.clock.Now().UTC())
	if untilDue > 0 {
		s.overdueWait = shortestScheduledWait
		return min(max(shortestScheduledWait, untilDue), s.pollInterval)
	}
	wait := min(s.overdueWait, s.pollInterval)
	s.overdueWait = min(s.overdueWait*2, s.pollInterval)
	return wait
}

func (s *scheduledTaskService) waitDone(timeout time.Duration) bool {
	return waitChan(s.done, timeout)
}

func (s *scheduledTaskService) isDone() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

type recurringProgress int

const (
	progressNone recurringProgress = iota
	progressAdvanced
	progressQueued
)

type catchUpWindow struct {
	revision int64
	first    time.Time
	last     time.Time
	cycle    int64
}

func (w catchUpWindow) covers(revision int64, fire time.Time) bool {
	return w.revision == revision && !fire.Before(w.first) && !fire.After(w.last)
}

type recurringTaskService struct {
	store            spi.ScheduleStore
	inspection       spi.InspectionStore
	ids              *idAllocator
	observer         *observers
	clock            Clock
	status           *runnerStatus
	checkInterval    time.Duration
	misfireThreshold time.Duration
	batchSize        int
	catchUpWindows   map[string]catchUpWindow
	cycle            int64
	outage           *outageLog
	logger           *slog.Logger
	done             chan struct{}
}

func newRecurringTaskService(
	store spi.ScheduleStore,
	inspection spi.InspectionStore,
	ids *idAllocator,
	observer *observers,
	clock Clock,
	status *runnerStatus,
	checkInterval time.Duration,
	batchSize int,
	logger *slog.Logger,
) *recurringTaskService {
	if logger == nil {
		logger = slog.Default()
	}
	threshold := max(minMisfireThreshold, checkInterval*2)
	return &recurringTaskService{
		store:            store,
		inspection:       inspection,
		ids:              ids,
		observer:         observer,
		clock:            clock,
		status:           status,
		checkInterval:    checkInterval,
		misfireThreshold: threshold,
		batchSize:        batchSize,
		catchUpWindows:   make(map[string]catchUpWindow),
		outage:           newOutageLog(logger, "Recurring task service", monotonicNanos),
		logger:           logger,
		done:             make(chan struct{}),
	}
}

func (s *recurringTaskService) start(ctx context.Context) {
	go s.run(ctx)
}

func (s *recurringTaskService) run(ctx context.Context) {
	defer close(s.done)
	for ctx.Err() == nil {
		if err := s.queueDueOccurrences(ctx); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			s.status.storeError(err)
			s.outage.failed(err, "recurring task service error")
		}
		sleepContext(ctx, s.checkInterval)
	}
}

func (s *recurringTaskService) queueDueOccurrences(ctx context.Context) error {
	queued := 0
	s.cycle++
	defer func() {
		for k, w := range s.catchUpWindows {
			if w.cycle != s.cycle {
				delete(s.catchUpWindows, k)
			}
		}
		if queued > 0 {
			s.logger.Info("recurring task service queued tasks", "count", queued)
		}
	}()

	for round := 0; round < maxRecurringRounds && ctx.Err() == nil; round++ {
		due, err := s.store.DueSchedules(ctx, s.clock.Now().UTC().Add(s.checkInterval), s.batchSize)
		if err != nil {
			return err
		}
		progressed := 0
		for _, d := range due {
			prog, err := s.commit(ctx, d)
			if err != nil {
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return err
				}
				s.status.storeError(err)
				s.outage.failed(err, "recurring task service could not reach store, ending round")
				return nil
			}
			if prog == progressQueued {
				queued++
			}
			if prog != progressNone {
				progressed++
			}
		}
		s.outage.succeeded()
		if progressed == 0 {
			break
		}
	}
	return nil
}

func (s *recurringTaskService) commit(ctx context.Context, d spi.DueSchedule) (recurringProgress, error) {
	def := d.Definition
	now := s.clock.Now().UTC()
	if def.IsFixedDelay() {
		return s.commitOccurrence(ctx, d, d.FireAt.Add(parkNeverDuration))
	}
	loc, err := cron.Zone(def.Zone)
	if err != nil {
		s.logger.Error("recurring task cannot be evaluated", "schedule", d.ScheduleID, "err", err)
		return s.pushAhead(ctx, d, err)
	}
	if def.Cron == nil {
		err := fmt.Errorf("missing cron expression")
		s.logger.Error("recurring task cannot be evaluated", "schedule", d.ScheduleID, "err", err)
		return s.pushAhead(ctx, d, err)
	}
	if err := cron.Validate(*def.Cron); err != nil {
		s.logger.Error("recurring task cannot be evaluated", "schedule", d.ScheduleID, "err", err)
		return s.pushAhead(ctx, d, err)
	}

	late := now.Sub(d.FireAt)
	if !d.Triggered && late > s.misfireThreshold {
		return s.misfired(ctx, d, now, loc, late)
	}

	misfire := misfireFromStored(def.Misfire, def.CatchUpMaxFires)
	catchesUp := misfire.Kind == MisfireKindCatchUp
	ahead := d.FireAt.After(now)
	if ahead && def.OverlapSkip {
		open, err := s.earlierOccurrenceMayBeOpen(ctx, d)
		if err != nil {
			return progressNone, err
		}
		if open {
			return progressNone, nil
		}
	}
	after := now
	if ahead || catchesUp {
		after = d.FireAt
	}
	next, err := s.nextOrPark(def, after, loc, d.FireAt)
	if err != nil {
		s.logger.Error("recurring task cannot be evaluated", "schedule", d.ScheduleID, "err", err)
		return s.pushAhead(ctx, d, err)
	}
	return s.commitOccurrence(ctx, d, next)
}

func (s *recurringTaskService) earlierOccurrenceMayBeOpen(ctx context.Context, d spi.DueSchedule) (bool, error) {
	if s.inspection == nil {
		return true, nil
	}
	rec, err := s.inspection.TaskByKey(ctx, overlapKeyPrefix+d.ScheduleID)
	if err != nil {
		return false, err
	}
	return rec != nil, nil
}

func (s *recurringTaskService) pushAhead(ctx context.Context, d spi.DueSchedule, cause error) (recurringProgress, error) {
	delay := max(brokenScheduleRetry, s.checkInterval*2)
	next := s.clock.Now().UTC().Add(delay)
	moved, err := s.store.SetNextFire(ctx, d.ScheduleID, d.Definition.Revision, d.FireAt, next)
	if err != nil {
		if errors.Is(err, ErrStore) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
			return progressNone, err
		}
		s.logger.Error("recurring task could not be moved ahead", "schedule", d.ScheduleID, "err", err)
		return progressNone, nil
	}
	if !moved {
		return progressNone, nil
	}
	detail := fmt.Sprintf("schedule %s cannot be evaluated (%s), its next fire moved from %s to %s",
		d.ScheduleID, errorTypeName(cause), timeutil.FormatISOInstant(d.FireAt), timeutil.FormatISOInstant(next))
	s.status.issue(IssueScheduleBroken, detail, nil)
	return progressAdvanced, nil
}

func (s *recurringTaskService) misfired(ctx context.Context, d spi.DueSchedule, now time.Time, loc *time.Location, late time.Duration) (recurringProgress, error) {
	def := d.Definition
	misfire := misfireFromStored(def.Misfire, def.CatchUpMaxFires)
	switch misfire.Kind {
	case MisfireKindSkip:
		next, err := s.nextOrPark(def, now, loc, d.FireAt)
		if err != nil {
			return s.pushAhead(ctx, d, err)
		}
		moved, err := s.store.SetNextFire(ctx, d.ScheduleID, def.Revision, d.FireAt, next)
		if err != nil {
			return progressNone, err
		}
		if moved {
			s.misfireIssue(d, late, "skipped, next at "+timeutil.FormatISOInstant(next))
			return progressAdvanced, nil
		}
		return progressNone, nil
	case MisfireKindCatchUp:
		return s.catchUp(ctx, d, now, loc, late, misfire.MaxFires)
	default:
		next, err := s.nextOrPark(def, now, loc, d.FireAt)
		if err != nil {
			return s.pushAhead(ctx, d, err)
		}
		s.misfireIssue(d, late, "firing once now")
		return s.commitOccurrence(ctx, d, next)
	}
}

func (s *recurringTaskService) catchUp(ctx context.Context, d spi.DueSchedule, now time.Time, loc *time.Location, late time.Duration, maxFires int) (recurringProgress, error) {
	def := d.Definition
	if kept, ok := s.catchUpWindows[d.ScheduleID]; ok {
		delete(s.catchUpWindows, d.ScheduleID)
		if kept.covers(def.Revision, d.FireAt) {
			if !d.FireAt.Equal(kept.last) {
				kept.cycle = s.cycle
				s.catchUpWindows[d.ScheduleID] = kept
			}
			next, err := s.nextOrPark(def, d.FireAt, loc, d.FireAt)
			if err != nil {
				return s.pushAhead(ctx, d, err)
			}
			return s.commitOccurrence(ctx, d, next)
		}
	}

	windowCap := min(maxFires, maxCatchUpScan)
	window := make([]time.Time, 0, windowCap+1)
	fire := d.FireAt
	hasFire := true
	scanned := 0
	for hasFire && !fire.After(now) && scanned < maxCatchUpScan {
		window = append(window, fire)
		if len(window) > maxFires {
			window = window[1:]
		}
		scanned++
		var err error
		fire, hasFire, err = cron.Next(*def.Cron, fire, loc)
		if err != nil {
			return s.pushAhead(ctx, d, err)
		}
	}
	if hasFire && !fire.After(now) {
		s.misfireIssue(d, late, fmt.Sprintf("more than %d fires missed, firing once now", maxCatchUpScan))
		next, err := s.nextOrPark(def, now, loc, d.FireAt)
		if err != nil {
			return s.pushAhead(ctx, d, err)
		}
		return s.commitOccurrence(ctx, d, next)
	}
	if scanned > maxFires {
		resume := window[0]
		moved, err := s.store.SetNextFire(ctx, d.ScheduleID, def.Revision, d.FireAt, resume)
		if err != nil {
			return progressNone, err
		}
		if moved {
			s.catchUpWindows[d.ScheduleID] = catchUpWindow{
				revision: def.Revision,
				first:    resume,
				last:     window[len(window)-1],
				cycle:    s.cycle,
			}
			s.misfireIssue(d, late, fmt.Sprintf("catching up the last %d fires from %s", maxFires, timeutil.FormatISOInstant(resume)))
			return progressAdvanced, nil
		}
		return progressNone, nil
	}
	if len(window) > 0 && !d.FireAt.Equal(window[len(window)-1]) {
		s.catchUpWindows[d.ScheduleID] = catchUpWindow{
			revision: def.Revision,
			first:    window[0],
			last:     window[len(window)-1],
			cycle:    s.cycle,
		}
	}
	next, err := s.nextOrPark(def, d.FireAt, loc, d.FireAt)
	if err != nil {
		return s.pushAhead(ctx, d, err)
	}
	return s.commitOccurrence(ctx, d, next)
}

func (s *recurringTaskService) misfireIssue(d spi.DueSchedule, late time.Duration, action string) {
	detail := fmt.Sprintf("schedule %s missed its fire at %s by %s: %s",
		d.ScheduleID, timeutil.FormatISOInstant(d.FireAt), timeutil.FormatISODuration(late), action)
	s.logger.Warn(detail)
	s.status.issue(IssueScheduleMisfire, detail, nil)
}

func (s *recurringTaskService) nextOrPark(def spi.StoredSchedule, after time.Time, loc *time.Location, fireAt time.Time) (time.Time, error) {
	next, ok, err := cron.Next(*def.Cron, after, loc)
	if err != nil {
		return time.Time{}, err
	}
	if !ok {
		s.logger.Warn("recurring task never fires again", "schedule", def.ScheduleID, "after", fireAt)
		return fireAt.Add(parkNeverDuration), nil
	}
	return next, nil
}

func (s *recurringTaskService) commitOccurrence(ctx context.Context, d spi.DueSchedule, next time.Time) (recurringProgress, error) {
	def := d.Definition
	id, err := s.ids.nextID(ctx)
	if err != nil {
		return progressNone, err
	}
	now := s.clock.Now().UTC()
	state := StateQueued
	if d.FireAt.After(now) {
		state = StateScheduled
	}
	fireAt := d.FireAt.UTC()
	schedID := d.ScheduleID
	occ := spi.TaskRecord{
		ID:             id,
		Revision:       firstRevision(),
		QueueID:        def.QueueID,
		TypeID:         def.TypeID,
		PayloadVersion: def.PayloadVersion,
		State:          state,
		MaxAttempts:    def.MaxAttempts,
		MaxRunTime:     cloneDurPtr(def.MaxRunTime),
		CreatedAt:      &now,
		DueAt:          &fireAt,
		EncodedPayload: cloneStrPtr(def.EncodedPayload),
		Account:        cloneStrPtr(def.Account),
		ScheduleID:     &schedID,
	}
	if def.IsFixedDelay() {
		occ.Headers = map[string]string{
			fixedDelayHeader: timeutil.FormatISODuration(*def.FixedDelay),
		}
	}
	if def.OverlapSkip {
		key := overlapKeyPrefix + d.ScheduleID
		occ.UniqueKey = &key
	}
	outcome, err := s.store.CommitSchedule(ctx, d, next, occ)
	if err != nil {
		return progressNone, err
	}
	switch outcome {
	case spi.CommitSkipped:
		detail := fmt.Sprintf("schedule %s skipped its fire at %s: the previous occurrence has not finished",
			d.ScheduleID, timeutil.FormatISOInstant(d.FireAt))
		s.logger.Info(detail)
		s.status.issue(IssueScheduleOverlap, detail, nil)
		return progressQueued, nil
	case spi.CommitStored:
		s.observer.emit(EventScheduleFired{
			ScheduleID: d.ScheduleID,
			TaskID:     occ.ID,
			FireAt:     d.FireAt,
		})
		return progressQueued, nil
	default:
		return progressNone, nil
	}
}

func (s *recurringTaskService) waitDone(timeout time.Duration) bool {
	return waitChan(s.done, timeout)
}

func (s *recurringTaskService) isDone() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

type maintenanceService struct {
	store              spi.FullStore
	names              *names
	retryPolicies      *retryPolicies
	observer           *observers
	clock              Clock
	status             *runnerStatus
	checkInterval      time.Duration
	purgeInterval      time.Duration
	retention          map[TaskState]time.Duration
	keepDead           bool
	failureDetail      FailureDetail
	batchSize          int
	purgeBatchSize     int
	runnerID           int
	runnerLabel        string
	runnerQueueIDs     map[int]struct{}
	runnerTypeIDs      map[int]struct{}
	runningFn          func() int
	acceptingFn        func() bool
	runnerStaleTimeout time.Duration
	nanoTime           func() int64
	logger             *slog.Logger

	lastCycleEnd    int64
	lastHeartbeat   int64
	heartbeatOutage *outageLog
	reclaimOutage   *outageLog
	expiryOutage    *outageLog
	purgeOutage     *outageLog

	hbCh     chan struct{}
	stopOnce sync.Once
	stopCh   chan struct{}
	done     chan struct{}
}

func newMaintenanceService(
	store spi.FullStore,
	nm *names,
	policies *retryPolicies,
	observer *observers,
	clock Clock,
	status *runnerStatus,
	checkInterval time.Duration,
	purgeInterval time.Duration,
	retention map[TaskState]time.Duration,
	keepDead bool,
	failureDetail FailureDetail,
	batchSize int,
	purgeBatchSize int,
	runnerID int,
	runnerLabel string,
	runnerQueueIDs map[int]struct{},
	runnerTypeIDs map[int]struct{},
	runningFn func() int,
	acceptingFn func() bool,
	runnerStaleTimeout time.Duration,
	nanoTime func() int64,
	logger *slog.Logger,
) *maintenanceService {
	if nanoTime == nil {
		nanoTime = monotonicNanos
	}
	if logger == nil {
		logger = slog.Default()
	}
	nowNanos := nanoTime()
	return &maintenanceService{
		store:              store,
		names:              nm,
		retryPolicies:      policies,
		observer:           observer,
		clock:              clock,
		status:             status,
		checkInterval:      checkInterval,
		purgeInterval:      purgeInterval,
		retention:          maps.Clone(retention),
		keepDead:           keepDead,
		failureDetail:      failureDetail,
		batchSize:          batchSize,
		purgeBatchSize:     purgeBatchSize,
		runnerID:           runnerID,
		runnerLabel:        runnerLabel,
		runnerQueueIDs:     maps.Clone(runnerQueueIDs),
		runnerTypeIDs:      maps.Clone(runnerTypeIDs),
		runningFn:          runningFn,
		acceptingFn:        acceptingFn,
		runnerStaleTimeout: runnerStaleTimeout,
		nanoTime:           nanoTime,
		logger:             logger,
		lastCycleEnd:       nowNanos,
		lastHeartbeat:      nowNanos,
		heartbeatOutage:    newOutageLog(logger, "Maintenance heartbeat", nanoTime),
		reclaimOutage:      newOutageLog(logger, "Maintenance lease reclaim", nanoTime),
		expiryOutage:       newOutageLog(logger, "Maintenance expiry of missed starts", nanoTime),
		purgeOutage:        newOutageLog(logger, "Maintenance purge", nanoTime),
		hbCh:               make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
		done:               make(chan struct{}),
	}
}

func (s *maintenanceService) start(workCtx context.Context) {
	go s.run(workCtx)
}

func (s *maintenanceService) heartbeatNow() {
	select {
	case s.hbCh <- struct{}{}:
	default:
	}
}

func (s *maintenanceService) stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

func (s *maintenanceService) stopping() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

func (s *maintenanceService) run(workCtx context.Context) {
	defer close(s.done)

	cycleTimer := time.NewTimer(s.checkInterval)
	purgeTimer := time.NewTimer(s.checkInterval)
	defer cycleTimer.Stop()
	defer purgeTimer.Stop()

	for {
		if s.stopping() {
			// Publish accepting=false before exiting so peer runners see the state immediately.
			if s.runnerID > 0 && workCtx.Err() == nil {
				s.heartbeat(workCtx)
			}
			return
		}
		select {
		case <-s.stopCh:
			if s.runnerID > 0 && workCtx.Err() == nil {
				s.heartbeat(workCtx)
			}
			return
		case <-workCtx.Done():
			return
		case <-s.hbCh:
			if s.heartbeat(workCtx) {
				s.status.maintained()
			}
		case <-cycleTimer.C:
			s.cycle(workCtx)
			cycleTimer.Reset(s.checkInterval)
		case <-purgeTimer.C:
			s.purge(workCtx)
			purgeTimer.Reset(s.purgeInterval)
		}
	}
}

func (s *maintenanceService) cycle(ctx context.Context) {
	seen := s.heartbeat(ctx)
	s.reclaimExpiredLeases(ctx)
	s.expireMissedStarts(ctx)
	if seen {
		s.status.maintained()
	}
	s.lastCycleEnd = s.nanoTime()
}

func (s *maintenanceService) cycleIfDue(ctx context.Context) {
	if s.nanoTime()-s.lastCycleEnd >= s.checkInterval.Nanoseconds() {
		s.cycle(ctx)
	}
}

func (s *maintenanceService) heartbeatIfDue(ctx context.Context) {
	if s.nanoTime()-s.lastHeartbeat >= s.checkInterval.Nanoseconds() {
		if s.heartbeat(ctx) {
			s.status.maintained()
		}
	}
}

func (s *maintenanceService) heartbeat(ctx context.Context) bool {
	s.lastHeartbeat = s.nanoTime()
	if s.runnerID <= 0 {
		return true
	}
	err := s.store.Heartbeat(ctx, s.runnerID, s.runnerLabel, s.runnerQueueIDs, s.runnerTypeIDs, s.runningFn(), s.acceptingFn())
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return false
		}
		s.status.storeError(err)
		s.heartbeatOutage.failed(err, "runner heartbeat failed", "runner", s.runnerID)
		return false
	}
	s.heartbeatOutage.succeeded()
	return true
}

func (s *maintenanceService) reclaimExpiredLeases(ctx context.Context) {
	for {
		expired, err := s.store.Reclaim(ctx, s.batchSize)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			s.status.storeError(err)
			s.reclaimOutage.failed(err, "error reclaiming expired leases")
			return
		}
		s.reclaimOutage.succeeded()
		handled := 0
		for _, e := range expired {
			if err := s.handleExpired(ctx, e); err != nil {
				s.logger.Error("could not handle expired lease", "task", e.ID, "err", err)
			} else {
				handled++
			}
		}
		more := len(expired) == s.batchSize && handled > 0 && !s.stopping() && ctx.Err() == nil
		if !more {
			return
		}
		s.heartbeatIfDue(ctx)
	}
}

func (s *maintenanceService) handleExpired(ctx context.Context, e spi.ExpiredLease) error {
	rec, err := s.store.Task(ctx, e.ID)
	if err != nil {
		if unreadable, ok := errors.AsType[*UnreadableTaskError](err); ok {
			return s.endUnreadable(ctx, e, unreadable)
		}
		return err
	}
	if e.CancelRequested {
		return s.cancelExpired(ctx, e, rec)
	}
	var retryAt *time.Time
	if e.Attempts < e.MaxAttempts && rec != nil {
		decision := s.decide(ctx, *rec)
		if !decision.Dead {
			t := timeutil.After(s.clock.Now().UTC(), decision.Delay)
			retryAt = &t
		}
	}
	now := s.clock.Now().UTC()
	typ := "lease-expired"
	msg := fmt.Sprintf("lease expired after attempt %d", e.Attempts)
	failure := FailureInfo{
		Attempt: e.Attempts,
		At:      &now,
		Type:    &typ,
		Message: &msg,
	}
	pause := pauseEffect(rec)
	outcome, err := s.store.FailExpired(ctx, e.ID, e.Revision, failure, retryAt, s.keepDead, pause)
	if err != nil {
		return err
	}
	s.logger.Warn("lease of task expired", "task", e.ID, "attempt", e.Attempts, "outcome", outcome.String())
	if outcome != spi.FailLost {
		s.observer.emit(s.leaseExpiredEvent(ctx, e, outcome == spi.FailDead))
	}
	if outcome == spi.FailDead {
		s.pauseParkedSchedule(rec, StateDead, pause)
	}
	return nil
}

func (s *maintenanceService) leaseExpiredEvent(ctx context.Context, e spi.ExpiredLease, dead bool) EventLeaseExpired {
	return EventLeaseExpired{
		ID:          e.ID,
		Queue:       s.names.queueNameOrUnknown(ctx, e.QueueID),
		Type:        s.names.typeNameOrUnknown(ctx, e.TypeID),
		Attempts:    e.Attempts,
		MaxAttempts: e.MaxAttempts,
		Dead:        dead,
	}
}

func (s *maintenanceService) pauseParkedSchedule(rec *spi.TaskRecord, ended TaskState, pause *spi.ScheduleEffect) {
	if rec == nil || pause == nil || !pause.IsApplied() {
		return
	}
	detail := fmt.Sprintf("schedule %s paused: occurrence ended %s", *rec.ScheduleID, ended.String())
	id := rec.ID
	s.status.issue(IssueSchedulePaused, detail, &id)
	s.logger.Warn(detail)
}

func (s *maintenanceService) endUnreadable(ctx context.Context, e spi.ExpiredLease, unreadable *UnreadableTaskError) error {
	now := s.clock.Now().UTC()
	typ := "unreadable-record"
	// Use the sanitized summary rather than unreadable.Error() so corrupt stored field
	// values from the underlying cause do not leak into FailureInfo or IssueCorruptTask.
	msg := unreadable.Msg
	if msg == "" {
		msg = "task has an unreadable stored value"
	}
	var failureMsg *string
	if s.failureDetail != FailureDetailTypeOnly {
		failureMsg = &msg
	}
	failure := FailureInfo{
		Attempt: e.Attempts,
		At:      &now,
		Type:    &typ,
		Message: failureMsg,
	}
	outcome, err := s.store.FailExpired(ctx, e.ID, e.Revision, failure, nil, s.keepDead, nil)
	if err != nil {
		return err
	}
	if outcome == spi.FailLost {
		return nil
	}
	id := e.ID
	s.status.issue(IssueCorruptTask, msg, &id)
	s.logger.Error("task has unreadable stored value, ended dead", "task", e.ID, "outcome", outcome.String(), "err", unreadable)
	s.observer.emit(s.leaseExpiredEvent(ctx, e, true))
	return nil
}

func (s *maintenanceService) cancelExpired(ctx context.Context, e spi.ExpiredLease, rec *spi.TaskRecord) error {
	reason := "cancel requested"
	if rec != nil && rec.CancelReason != nil {
		reason = *rec.CancelReason
	}
	pause := pauseEffect(rec)
	applied, err := s.store.FinishCancelledExpired(ctx, e.ID, e.Revision, &reason, true, pause)
	if err != nil {
		return err
	}
	s.logger.Warn("lease of cancelled task expired, task ended cancelled", "task", e.ID, "applied", applied)
	if applied && rec != nil {
		v, err := s.names.view(ctx, *rec)
		if err == nil {
			s.observer.emit(EventCancelled{Task: v, Reason: reason, Outcome: OutcomeApplied})
		}
		s.pauseParkedSchedule(rec, StateCancelled, pause)
	}
	return nil
}

func (s *maintenanceService) decide(ctx context.Context, rec spi.TaskRecord) RetryDecision {
	policy := s.retryPolicies.resolve(rec.RetryPolicy)
	if policy == nil {
		name := ""
		if rec.RetryPolicy != nil {
			name = *rec.RetryPolicy
		}
		id := rec.ID
		s.status.issue(IssueRetryPolicy, "unknown retry policy "+name, &id)
		s.logger.Warn("expired task names unknown retry policy, using default", "task", rec.ID, "policy", name)
		policy = s.retryPolicies.defaultPolicy()
	}
	v, err := s.names.view(ctx, rec)
	if err != nil {
		v = NewTaskView(rec, s.names.queueNameOrUnknown(ctx, rec.QueueID), s.names.typeNameOrUnknown(ctx, rec.TypeID))
	}
	var decision RetryDecision
	var panicked any
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = r
			}
		}()
		decision = policy.Decide(v, nil)
	}()
	if panicked != nil {
		pErr := &panicError{value: panicked}
		desc := failureText(s.failureDetail, pErr)
		s.logger.Error("retry policy panicked for expired task, retrying immediately", "task", rec.ID, "err", desc)
		id := rec.ID
		s.status.issue(IssueRetryPolicy, desc, &id)
		return RetryAfter(0)
	}
	return decision
}

func (s *maintenanceService) expireMissedStarts(ctx context.Context) {
	for {
		tasks, err := s.store.Expire(ctx, s.batchSize)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			s.status.storeError(err)
			s.expiryOutage.failed(err, "error expiring tasks")
			return
		}
		s.expiryOutage.succeeded()
		for _, t := range tasks {
			s.observer.emit(EventExpired{
				ID:    t.ID,
				Queue: s.names.queueNameOrUnknown(ctx, t.QueueID),
				Type:  s.names.typeNameOrUnknown(ctx, t.TypeID),
			})
		}
		if len(tasks) > 0 {
			s.logger.Info("expired tasks that missed startBy", "count", len(tasks))
		}
		more := len(tasks) == s.batchSize && !s.stopping() && ctx.Err() == nil
		if !more {
			return
		}
		s.heartbeatIfDue(ctx)
	}
}

var terminalPurgeOrder = []TaskState{
	StateSucceeded,
	StateDead,
	StateCancelled,
	StateExpired,
}

func (s *maintenanceService) purge(ctx context.Context) {
	for _, state := range terminalPurgeOrder {
		ret, ok := s.retention[state]
		if !ok {
			continue
		}
		var removed int64
		for {
			batch, err := s.store.Purge(ctx, state, ret, s.purgeBatchSize)
			if err != nil {
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return
				}
				s.status.storeError(err)
				s.purgeOutage.failed(err, "error purging finished tasks")
				return
			}
			removed += batch
			more := batch == int64(s.purgeBatchSize) && !s.stopping() && ctx.Err() == nil
			if !more {
				break
			}
			s.cycleIfDue(ctx)
		}
		if removed > 0 {
			s.logger.Info("purged finished tasks", "state", state.String(), "count", removed)
			s.observer.emit(EventPurged{State: state, Count: removed})
		}
	}
	for {
		released, err := s.store.ReleaseKeys(ctx, s.purgeBatchSize)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			s.status.storeError(err)
			s.purgeOutage.failed(err, "error releasing unique keys")
			return
		}
		more := released == s.purgeBatchSize && !s.stopping() && ctx.Err() == nil
		if !more {
			break
		}
		s.cycleIfDue(ctx)
	}
	runners, err := s.store.PurgeRunners(ctx, s.runnerStaleTimeout)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return
		}
		s.status.storeError(err)
		s.purgeOutage.failed(err, "error purging stale runners")
		return
	}
	if runners > 0 {
		s.logger.Info("removed stale runners", "count", runners, "stale_after", s.runnerStaleTimeout)
	}
	s.purgeOutage.succeeded()
}

func (s *maintenanceService) waitDone(timeout time.Duration) bool {
	return waitChan(s.done, timeout)
}

func (s *maintenanceService) isDone() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}
