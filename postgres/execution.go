package postgres

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
)

// Enqueue stores a single task atomically and reports whether it was stored or collided.
func (s *Store) Enqueue(ctx context.Context, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	outcomes, err := s.EnqueueAll(ctx, []spi.TaskRecord{task})
	if err != nil {
		return spi.EnqueueOutcome{}, err
	}
	return outcomes[0], nil
}

// EnqueueAll stores tasks in batches, classifying existing IDs and duplicate unique keys.
func (s *Store) EnqueueAll(ctx context.Context, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	if len(tasks) == 0 {
		return []spi.EnqueueOutcome{}, nil
	}
	return s.enqueueAll(ctx, s.db, false, tasks)
}

// EnqueueTx stores a task inside the caller's transaction without committing or rolling it back.
func (s *Store) EnqueueTx(ctx context.Context, tx pgx.Tx, rec spi.TaskRecord) (spi.EnqueueOutcome, error) {
	if isNilTx(tx) {
		return spi.EnqueueOutcome{}, spi.Validation("tx is required")
	}
	outcomes, err := s.enqueueAll(ctx, tx, true, []spi.TaskRecord{rec})
	if err != nil {
		return spi.EnqueueOutcome{}, err
	}
	return outcomes[0], nil
}

func (s *Store) enqueueAll(ctx context.Context, q querier, inTx bool, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	for i := range tasks {
		if err := spi.RequireKey(tasks[i].UniqueKey); err != nil {
			return nil, err
		}
	}

	outcomes := make([]spi.EnqueueOutcome, len(tasks))
	pending := make([]int, len(tasks))
	for i := range tasks {
		pending[i] = i
	}

	// Inside a caller transaction locks live until commit, so release expired keys before inserting
	// when a batch touches multiple keys to keep lock acquisition in key order.
	releaseFirst := inTx && distinctKeysCount(tasks) > 1

	for round := 0; round < settleRounds && len(pending) > 0; round++ {
		batch := make([]spi.TaskRecord, len(pending))
		for i, idx := range pending {
			batch[i] = tasks[idx]
		}
		if releaseFirst {
			if err := s.releaseExpiredKeys(ctx, q, batch); err != nil {
				return nil, wrapErr(err)
			}
		}
		stored, err := s.insertTasks(ctx, q, batch)
		if err != nil {
			return nil, wrapErr(err)
		}
		var unresolved []int
		for _, idx := range pending {
			id := tasks[idx].ID
			if _, ok := stored[id]; ok {
				// A repeated ID within one batch is stored once, for its first occurrence.
				delete(stored, id)
				outcomes[idx] = spi.OutcomeStored()
			} else {
				unresolved = append(unresolved, idx)
			}
		}
		pending, err = s.classifyUnresolved(ctx, q, tasks, unresolved, outcomes)
		if err != nil {
			return nil, wrapErr(err)
		}
	}

	if len(pending) > 0 {
		return nil, spi.StoreErrorf("enqueue did not settle for task %d", tasks[pending[0]].ID)
	}
	return outcomes, nil
}

func distinctKeysCount(tasks []spi.TaskRecord) int {
	keys := make(map[string]struct{})
	for i := range tasks {
		if tasks[i].UniqueKey != nil {
			keys[*tasks[i].UniqueKey] = struct{}{}
		}
	}
	return len(keys)
}

func (s *Store) releaseExpiredKeys(ctx context.Context, q querier, batch []spi.TaskRecord) error {
	keys := uniqueNonNilKeys(batch)
	if len(keys) == 0 {
		return nil
	}
	var released int64
	return q.QueryRow(ctx, s.releaseExpiredKeysSQL, keys).Scan(&released)
}

func uniqueNonNilKeys(batch []spi.TaskRecord) []string {
	seen := make(map[string]struct{})
	var keys []string
	for i := range batch {
		if batch[i].UniqueKey == nil {
			continue
		}
		k := *batch[i].UniqueKey
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	return keys
}

func (s *Store) insertTasks(ctx context.Context, q querier, requested []spi.TaskRecord) (map[int64]struct{}, error) {
	// Deduplicate by ID first so ORDER BY unique_key cannot swap which duplicate request wins.
	seen := make(map[int64]struct{}, len(requested))
	batch := make([]spi.TaskRecord, 0, len(requested))
	for i := range requested {
		id := requested[i].ID
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		batch = append(batch, requested[i])
	}

	n := len(batch)
	ids := make([]int64, n)
	revisions := make([]int32, n)
	queueIDs := make([]int32, n)
	typeIDs := make([]int32, n)
	payloadVersions := make([]int32, n)
	maxAttempts := make([]int32, n)
	created := make([]*time.Time, n)
	due := make([]*time.Time, n)
	data := make([]*string, n)
	account := make([]*string, n)
	headers := make([]*string, n)
	uniqueKey := make([]*string, n)
	keyKeep := make([]*int64, n)
	retryPolicy := make([]*string, n)
	scheduleID := make([]*string, n)
	retryOf := make([]*int64, n)
	startBy := make([]*time.Time, n)
	maxRunTime := make([]*int32, n)

	for i := range batch {
		t := &batch[i]
		ids[i] = t.ID
		revisions[i] = int32(t.Revision)
		queueIDs[i] = int32(t.QueueID)
		typeIDs[i] = int32(t.TypeID)
		payloadVersions[i] = int32(t.PayloadVersion)
		maxAttempts[i] = int32(t.MaxAttempts)
		created[i] = spi.TruncateMillisPtr(t.CreatedAt)
		due[i] = spi.TruncateMillisPtr(t.DueAt)
		data[i] = t.EncodedPayload
		account[i] = t.Account
		encodedHeaders, err := spi.EncodeHeaders(t.Headers)
		if err != nil {
			return nil, err
		}
		headers[i] = encodedHeaders
		uniqueKey[i] = t.UniqueKey
		if t.UniqueKey != nil && t.KeyKeep != nil {
			ms := t.KeyKeep.Milliseconds()
			keyKeep[i] = &ms
		}
		retryPolicy[i] = t.RetryPolicy
		scheduleID[i] = t.ScheduleID
		retryOf[i] = t.RetryOf
		startBy[i] = spi.TruncateMillisPtr(t.StartBy)
		mr, err := durationInt32MillisPtr(t.MaxRunTime)
		if err != nil {
			return nil, err
		}
		maxRunTime[i] = mr
	}

	rows, err := q.Query(ctx, s.insertSQL,
		ids,
		revisions,
		queueIDs,
		typeIDs,
		payloadVersions,
		maxAttempts,
		created,
		due,
		data,
		account,
		headers,
		uniqueKey,
		keyKeep,
		retryPolicy,
		scheduleID,
		retryOf,
		startBy,
		maxRunTime,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	stored := make(map[int64]struct{}, n)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		stored[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return stored, nil
}

func (s *Store) classifyUnresolved(
	ctx context.Context,
	q querier,
	tasks []spi.TaskRecord,
	unresolved []int,
	outcomes []spi.EnqueueOutcome,
) ([]int, error) {
	if len(unresolved) == 0 {
		return nil, nil
	}

	unresolvedIDs := make([]int64, len(unresolved))
	for i, idx := range unresolved {
		unresolvedIDs[i] = tasks[idx].ID
	}
	existingIDs := make(map[int64]struct{})
	idRows, err := q.Query(ctx, "SELECT id FROM "+s.task+" WHERE id = ANY($1::bigint[])", unresolvedIDs)
	if err != nil {
		return nil, err
	}
	for idRows.Next() {
		var id int64
		if err := idRows.Scan(&id); err != nil {
			idRows.Close()
			return nil, err
		}
		existingIDs[id] = struct{}{}
	}
	if err := idRows.Err(); err != nil {
		idRows.Close()
		return nil, err
	}
	idRows.Close()

	keySet := make(map[string]struct{})
	var keys []string
	for _, idx := range unresolved {
		if tasks[idx].UniqueKey != nil {
			k := *tasks[idx].UniqueKey
			if _, dup := keySet[k]; !dup {
				keySet[k] = struct{}{}
				keys = append(keys, k)
			}
		}
	}

	holders := make(map[string]int64)
	expired := make(map[string]struct{})
	if len(keys) > 0 {
		keyRows, err := q.Query(ctx,
			"SELECT unique_key, id, COALESCE(key_until <= "+nowExpr+", false) FROM "+s.task+
				" WHERE unique_key = ANY($1::text[])",
			keys,
		)
		if err != nil {
			return nil, err
		}
		for keyRows.Next() {
			var k string
			var holderID int64
			var isExpired bool
			if err := keyRows.Scan(&k, &holderID, &isExpired); err != nil {
				keyRows.Close()
				return nil, err
			}
			holders[k] = holderID
			if isExpired {
				expired[k] = struct{}{}
			}
		}
		if err := keyRows.Err(); err != nil {
			keyRows.Close()
			return nil, err
		}
		keyRows.Close()
	}

	var retry []int
	for _, idx := range unresolved {
		t := &tasks[idx]
		if _, exists := existingIDs[t.ID]; exists {
			outcomes[idx] = spi.OutcomeExists()
		} else if t.UniqueKey != nil {
			if holderID, held := holders[*t.UniqueKey]; held {
				if _, isExpired := expired[*t.UniqueKey]; isExpired {
					retry = append(retry, idx)
				} else {
					outcomes[idx] = spi.OutcomeDuplicateKey(holderID)
				}
			} else {
				retry = append(retry, idx)
			}
		} else {
			retry = append(retry, idx)
		}
	}

	if len(expired) > 0 {
		retryBatch := make([]spi.TaskRecord, len(retry))
		for i, idx := range retry {
			retryBatch[i] = tasks[idx]
		}
		if err := s.releaseExpiredKeys(ctx, q, retryBatch); err != nil {
			return nil, err
		}
	}
	return retry, nil
}

// Claim atomically leases queued tasks across granted queues in a single two-pass statement.
func (s *Store) Claim(ctx context.Context, req spi.ClaimRequest) ([]spi.TaskRecord, error) {
	if req.Count <= 0 || len(req.Grants) == 0 || (req.KnownTypeIDs != nil && len(req.KnownTypeIDs) == 0) {
		return []spi.TaskRecord{}, nil
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	queueIDs := make([]int32, len(req.Grants))
	shares := make([]int32, len(req.Grants))
	caps := make([]int32, len(req.Grants))
	for i, g := range req.Grants {
		queueIDs[i] = int32(g.QueueID)
		shares[i] = int32(min(g.Share, req.Count))
		caps[i] = int32(g.Cap)
	}

	var (
		rows pgx.Rows
		err  error
	)
	if req.KnownTypeIDs != nil {
		rows, err = s.db.Query(ctx, s.claimKnownTypesSQL,
			s.sortedTypes(req.KnownTypeIDs),
			queueIDs,
			shares,
			caps,
			int64(req.Count),
			req.RunnerID,
			req.Lease.Milliseconds(),
		)
	} else {
		rows, err = s.db.Query(ctx, s.claimSQL,
			queueIDs,
			shares,
			caps,
			int64(req.Count),
			req.RunnerID,
			req.Lease.Milliseconds(),
		)
	}
	if err != nil {
		return nil, wrapErr(err)
	}

	result := make([]spi.TaskRecord, 0, req.Count)
	var unreadable []int64
	for rows.Next() {
		rec, err := scanTaskRow(rows)
		if err != nil {
			if ue, ok := errors.AsType[*spi.UnreadableTaskError](err); ok {
				unreadable = append(unreadable, ue.TaskID)
				continue
			}
			rows.Close()
			return nil, wrapErr(err)
		}
		result = append(result, rec)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, wrapErr(err)
	}
	rows.Close()

	if len(unreadable) > 0 {
		if _, err := s.db.Exec(ctx, s.endLeasesSQL, unreadable, req.RunnerID); err != nil {
			return nil, wrapErr(err)
		}
	}
	return result, nil
}

// Caching the sorted slice avoids re-sorting thousands of type IDs on every claim scan.
func (s *Store) sortedTypes(ids map[int]struct{}) []int32 {
	if last := s.lastTypes.Load(); last != nil && maps.Equal(last.ids, ids) {
		return last.sorted
	}
	sorted := make([]int32, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, int32(id))
	}
	slices.Sort(sorted)
	s.lastTypes.Store(&sortedTypes{
		ids:    maps.Clone(ids),
		sorted: sorted,
	})
	return sorted
}

// Renew extends unexpired leases and reports ownership and cancellation status for each ref.
func (s *Store) Renew(ctx context.Context, leases []spi.LeaseRef, lease time.Duration) ([]spi.LeaseStatus, error) {
	if len(leases) == 0 {
		return []spi.LeaseStatus{}, nil
	}
	ids := make([]int64, len(leases))
	revisions := make([]int32, len(leases))
	for i, ref := range leases {
		ids[i] = ref.ID
		revisions[i] = int32(ref.Revision)
	}

	rows, err := s.db.Query(ctx, s.renewSQL, ids, revisions, lease.Milliseconds())
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	cancelByLease := make(map[spi.LeaseRef]bool, len(leases))
	for rows.Next() {
		var id int64
		var rev int
		var cancelReq bool
		if err := rows.Scan(&id, &rev, &cancelReq); err != nil {
			return nil, wrapErr(err)
		}
		cancelByLease[spi.LeaseRef{ID: id, Revision: rev}] = cancelReq
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}

	statuses := make([]spi.LeaseStatus, len(leases))
	for i, ref := range leases {
		cancelReq, owned := cancelByLease[ref]
		statuses[i] = spi.LeaseStatus{
			ID:              ref.ID,
			Owned:           owned,
			CancelRequested: owned && cancelReq,
		}
	}
	return statuses, nil
}

// Ack completes a leased task, deleting it or transitioning it to SUCCEEDED, with an optional ScheduleEffect.
func (s *Store) Ack(ctx context.Context, id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	if effect == nil {
		return s.ackStatement(ctx, s.db, id, revision, keep, keepPayload)
	}
	var acked, applied bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockSchedule(ctx, tx, effect.ScheduleID()); err != nil {
			return err
		}
		var err error
		acked, err = s.ackStatement(ctx, tx, id, revision, keep, keepPayload)
		if err != nil {
			return err
		}
		if acked {
			applied, err = s.applyEffect(ctx, tx, effect)
			return err
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if applied {
		effect.MarkApplied()
	}
	return acked, nil
}

func (s *Store) ackStatement(ctx context.Context, q querier, id int64, revision int, keep, keepPayload bool) (bool, error) {
	var count int64
	if err := q.QueryRow(ctx, s.ackSQL, id, revision, keep, keepPayload).Scan(&count); err != nil {
		return false, wrapErr(err)
	}
	return count == 1, nil
}

// AckAll completes a batch of leased tasks in one statement ordered by ID to avoid deadlocks.
func (s *Store) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	if len(leases) == 0 {
		return []bool{}, nil
	}
	ids := make([]int64, len(leases))
	revisions := make([]int32, len(leases))
	for i, ref := range leases {
		ids[i] = ref.ID
		revisions[i] = int32(ref.Revision)
	}

	rows, err := s.db.Query(ctx, s.ackAllSQL, ids, revisions, keep, keepPayload)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	applied := make(map[spi.LeaseRef]struct{}, len(leases))
	for rows.Next() {
		var id int64
		var rev int
		if err := rows.Scan(&id, &rev); err != nil {
			return nil, wrapErr(err)
		}
		applied[spi.LeaseRef{ID: id, Revision: rev}] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}

	out := make([]bool, len(leases))
	for i, ref := range leases {
		if _, ok := applied[ref]; ok {
			delete(applied, ref)
			out[i] = true
		}
	}
	return out, nil
}

// Fail records a task failure, either scheduling a retry or transitioning to DEAD.
func (s *Store) Fail(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return s.failTask(ctx, false, id, revision, failure, retryAt, keepDead, effect)
}

// FailExpired records a failure only if the task's lease has already expired.
func (s *Store) FailExpired(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return s.failTask(ctx, true, id, revision, failure, retryAt, keepDead, effect)
}

func (s *Store) failTask(
	ctx context.Context,
	onlyIfExpired bool,
	id int64,
	revision int,
	failure spi.FailureInfo,
	retryAt *time.Time,
	keepDead bool,
	effect *spi.ScheduleEffect,
) (spi.FailOutcome, error) {
	var outcome spi.FailOutcome
	var applied bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if effect != nil {
			if _, err := s.lockSchedule(ctx, tx, effect.ScheduleID()); err != nil {
				return err
			}
		}
		var err error
		outcome, err = s.failLocked(ctx, tx, onlyIfExpired, id, revision, failure, retryAt, keepDead)
		if err != nil {
			return err
		}
		if outcome == spi.FailDead && effect != nil {
			applied, err = s.applyEffect(ctx, tx, effect)
			return err
		}
		return nil
	})
	if err != nil {
		return spi.FailLost, err
	}
	if applied {
		effect.MarkApplied()
	}
	return outcome, nil
}

func (s *Store) failLocked(
	ctx context.Context,
	tx pgx.Tx,
	onlyIfExpired bool,
	id int64,
	revision int,
	failure spi.FailureInfo,
	retryAt *time.Time,
	keepDead bool,
) (spi.FailOutcome, error) {
	var (
		attempts     int
		maxAttempts  int
		failuresJSON *string
		holdsKey     bool
		expired      bool
	)
	err := tx.QueryRow(ctx, s.failLockSQL, id, revision).
		Scan(&attempts, &maxAttempts, &failuresJSON, &holdsKey, &expired)
	if errors.Is(err, pgx.ErrNoRows) {
		return spi.FailLost, nil
	}
	if err != nil {
		return spi.FailLost, err
	}
	if onlyIfExpired && !expired {
		return spi.FailLost, nil
	}

	dead := retryAt == nil || attempts >= maxAttempts
	if dead && !keepDead {
		sql := "DELETE FROM " + s.task + " WHERE id = $1"
		if holdsKey {
			sql = "UPDATE " + s.task + " SET" + toKeyOnlySQL + ", revision = revision + 1," + keyWindowSQL + " WHERE id = $1"
		}
		if _, err := tx.Exec(ctx, sql, id); err != nil {
			return spi.FailLost, err
		}
		return spi.FailDead, nil
	}

	var failures []spi.FailureInfo
	if failuresJSON != nil {
		if old, decErr := spi.DecodeFailures(*failuresJSON); decErr == nil {
			failures = append(failures, old...)
		}
		// Unreadable stored failures are dropped so the task can still finish or retry.
	}
	failures = append(failures, failure)
	if len(failures) > maxFailures {
		failures = failures[len(failures)-maxFailures:]
	}
	encoded, err := spi.EncodeFailures(failures)
	if err != nil {
		return spi.FailLost, err
	}

	if dead {
		_, err := tx.Exec(ctx,
			"UPDATE "+s.task+" SET state = 4, revision = revision + 1,"+
				" state_changed = "+nowExpr+", lease_until = NULL, failures = $1::jsonb,"+
				keyReleaseSQL+" WHERE id = $2",
			encoded, id,
		)
		if err != nil {
			return spi.FailLost, err
		}
		return spi.FailDead, nil
	}

	_, err = tx.Exec(ctx,
		"UPDATE "+s.task+" SET state = 1, due = $1, revision = revision + 1,"+
			" state_changed = "+nowExpr+", lease_until = NULL, worker_id = NULL, failures = $2::jsonb WHERE id = $3",
		spi.TruncateMillis(*retryAt), encoded, id,
	)
	if err != nil {
		return spi.FailLost, err
	}
	return spi.FailRetried, nil
}

// Reschedule moves a leased task back to SCHEDULED at dueAt without consuming an attempt.
func (s *Store) Reschedule(ctx context.Context, id int64, revision int, dueAt time.Time) (bool, error) {
	if err := spi.RequireDue(&dueAt); err != nil {
		return false, err
	}
	return s.execAffectedOne(ctx, s.db, s.rescheduleSQL, spi.TruncateMillis(dueAt), id, revision)
}

// Unclaim returns a leased task to QUEUED without consuming an attempt.
func (s *Store) Unclaim(ctx context.Context, id int64, revision int) (bool, error) {
	return s.execAffectedOne(ctx, s.db, s.unclaimSQL, id, revision)
}

// SaveSteps persists the durable step results of a leased task.
func (s *Store) SaveSteps(ctx context.Context, id int64, revision int, steps map[string]spi.StepResult) (bool, error) {
	encoded, err := spi.EncodeSteps(steps)
	if err != nil {
		return false, wrapErr(err)
	}
	return s.execAffectedOne(ctx, s.db, s.saveStepsSQL, encoded, id, revision)
}

// Progress updates the free-form progress indicator of a leased task.
func (s *Store) Progress(ctx context.Context, id int64, revision int, progress *string) (bool, error) {
	return s.execAffectedOne(ctx, s.db, s.progressSQL, progress, id, revision)
}

// FinishCancelled transitions a leased task to CANCELLED with an optional ScheduleEffect.
func (s *Store) FinishCancelled(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return s.finishCancelled(ctx, s.finishCancelledSQL, id, revision, reason, keepPayload, effect)
}

// FinishCancelledExpired transitions an expired leased task to CANCELLED with an optional ScheduleEffect.
func (s *Store) FinishCancelledExpired(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return s.finishCancelled(ctx, s.finishCancelledExpiredSQL, id, revision, reason, keepPayload, effect)
}

func (s *Store) finishCancelled(ctx context.Context, sql string, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	var finished, applied bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if effect != nil {
			if _, err := s.lockSchedule(ctx, tx, effect.ScheduleID()); err != nil {
				return err
			}
		}
		var err error
		finished, err = s.execAffectedOne(ctx, tx, sql, reason, keepPayload, id, revision)
		if err != nil || !finished {
			return err
		}
		if effect != nil {
			applied, err = s.applyEffect(ctx, tx, effect)
			return err
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if applied {
		effect.MarkApplied()
	}
	return finished, nil
}

func isNilTx(tx pgx.Tx) bool {
	if tx == nil {
		return true
	}
	return isNilDB(tx)
}
