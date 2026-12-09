package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// Enqueue stores a single task atomically.
func (s *Store) Enqueue(ctx context.Context, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	outcomes, err := s.EnqueueAll(ctx, []spi.TaskRecord{task})
	if err != nil {
		return spi.EnqueueOutcome{}, err
	}
	return outcomes[0], nil
}

// EnqueueAll stores all tasks in one BEGIN IMMEDIATE transaction.
func (s *Store) EnqueueAll(ctx context.Context, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	if len(tasks) == 0 {
		return []spi.EnqueueOutcome{}, nil
	}
	for _, t := range tasks {
		if err := spi.RequireKey(t.UniqueKey); err != nil {
			return nil, err
		}
	}
	var outcomes []spi.EnqueueOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		outcomes, err = s.enqueueAllOn(ctx, conn, tasks)
		return err
	})
	return outcomes, err
}

// EnqueueTx stores a task on the caller's transaction or connection without committing,
// rolling back, or closing it. The task becomes visible only when the caller commits.
func (s *Store) EnqueueTx(ctx context.Context, exec ExecQueryer, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	if exec == nil {
		return spi.EnqueueOutcome{}, spi.Validation("transaction or connection is required")
	}
	if err := spi.RequireKey(task.UniqueKey); err != nil {
		return spi.EnqueueOutcome{}, err
	}
	outcomes, err := s.enqueueAllOn(ctx, exec, []spi.TaskRecord{task})
	if err != nil {
		return spi.EnqueueOutcome{}, wrapErr(err)
	}
	return outcomes[0], nil
}

func (s *Store) enqueueAllOn(ctx context.Context, exec ExecQueryer, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	now := s.nowMillis()
	keys := make([]string, 0, len(tasks))
	for _, t := range tasks {
		if t.UniqueKey != nil {
			keys = append(keys, *t.UniqueKey)
		}
	}
	if err := s.releaseExpiredKeys(ctx, exec, now, keys); err != nil {
		return nil, err
	}

	outcomes := make([]spi.EnqueueOutcome, 0, len(tasks))
	for _, t := range tasks {
		headers, err := spi.EncodeHeaders(t.Headers)
		if err != nil {
			return nil, err
		}
		args := insertValues(t, now, headers)

		var outcome spi.EnqueueOutcome
		settled := false
		// On a caller's connection without an open transaction each statement commits on its own,
		// so a row that blocked the insert can vanish before classify runs; retry up to three rounds.
		for round := 0; round < 3 && !settled; round++ {
			if round > 0 && t.UniqueKey != nil {
				if err := s.releaseExpiredKeys(ctx, exec, now, []string{*t.UniqueKey}); err != nil {
					return nil, err
				}
			}
			n, err := execRows(ctx, exec, s.insertSQL, args...)
			if err != nil {
				return nil, err
			}
			if n == 1 {
				outcome = spi.OutcomeStored()
				settled = true
				continue
			}
			outcome, settled, err = s.classify(ctx, exec, t)
			if err != nil {
				return nil, err
			}
		}
		if !settled {
			return nil, spi.StoreErrorf("enqueue did not settle for task %d", t.ID)
		}
		outcomes = append(outcomes, outcome)
	}
	return outcomes, nil
}

func insertValues(t spi.TaskRecord, now int64, headers *string) []any {
	due := now
	if t.DueAt != nil {
		due = t.DueAt.UnixMilli()
	}
	state := spi.StateQueued.Code()
	if due > now {
		state = spi.StateScheduled.Code()
	}
	created := now
	if t.CreatedAt != nil {
		created = t.CreatedAt.UnixMilli()
	}
	var keyKeep any
	if t.UniqueKey != nil && t.KeyKeep != nil {
		keyKeep = t.KeyKeep.Milliseconds()
	}
	return []any{
		t.ID,
		t.Revision,
		t.QueueID,
		t.TypeID,
		t.PayloadVersion,
		state,
		t.MaxAttempts,
		created,
		due,
		now,
		strArg(t.EncodedPayload),
		strArg(t.Account),
		strArg(headers),
		strArg(t.UniqueKey),
		keyKeep,
		strArg(t.RetryPolicy),
		strArg(t.ScheduleID),
		int64Arg(t.RetryOf),
		epochMillisPtr(t.StartBy),
		durationMillisPtr(t.MaxRunTime),
	}
}

func (s *Store) classify(ctx context.Context, exec ExecQueryer, t spi.TaskRecord) (spi.EnqueueOutcome, bool, error) {
	var one int
	err := exec.QueryRowContext(ctx, "SELECT 1 FROM "+s.task+" WHERE id = ?", t.ID).Scan(&one)
	if err == nil {
		return spi.OutcomeExists(), true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return spi.EnqueueOutcome{}, false, err
	}
	if t.UniqueKey != nil {
		var holder int64
		err = exec.QueryRowContext(ctx, "SELECT id FROM "+s.task+" WHERE unique_key = ?", *t.UniqueKey).Scan(&holder)
		if err == nil {
			return spi.OutcomeDuplicateKey(holder), true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return spi.EnqueueOutcome{}, false, err
		}
	}
	return spi.EnqueueOutcome{}, false, nil
}

// releaseExpiredKeys frees keys whose keep window has ended using write-only statements
// so a caller's deferred transaction takes the write lock immediately instead of upgrading
// from a read snapshot and failing with SQLITE_BUSY.
func (s *Store) releaseExpiredKeys(ctx context.Context, exec ExecQueryer, now int64, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(keys))
	distinct := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			distinct = append(distinct, k)
		}
	}
	b, err := json.Marshal(distinct)
	if err != nil {
		return err
	}
	keysJSON := string(b)
	if _, err := exec.ExecContext(
		ctx,
		"DELETE FROM "+s.task+" WHERE unique_key IN (SELECT value FROM json_each(?2)) AND key_until <= ?1"+
			" AND state = "+strconv.Itoa(keyOnlyState),
		now,
		keysJSON,
	); err != nil {
		return err
	}
	_, err = exec.ExecContext(
		ctx,
		"UPDATE "+s.task+" SET unique_key = NULL, key_until = NULL"+
			" WHERE unique_key IN (SELECT value FROM json_each(?2)) AND key_until <= ?1"+
			" AND state <> "+strconv.Itoa(keyOnlyState),
		now,
		keysJSON,
	)
	return err
}

func (s *Store) releaseSelected(ctx context.Context, conn *sql.Conn, now int64, selection string, more ...any) (int, error) {
	args := make([]any, 0, len(more)+1)
	args = append(args, now)
	args = append(args, more...)

	var keyOnly []int64
	var finished []int64
	rows, err := conn.QueryContext(ctx, selection, args...)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
		var id int64
		var state int
		if err := rows.Scan(&id, &state); err != nil {
			_ = rows.Close()
			return 0, err
		}
		if state == keyOnlyState {
			keyOnly = append(keyOnly, id)
		} else {
			finished = append(finished, id)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	var released int64
	if len(keyOnly) > 0 {
		n, err := execRows(
			ctx,
			conn,
			"DELETE FROM "+s.task+" WHERE id IN (SELECT value FROM json_each(?)) AND state = "+strconv.Itoa(keyOnlyState),
			int64SliceJSON(keyOnly),
		)
		if err != nil {
			return 0, err
		}
		released += n
	}
	if len(finished) > 0 {
		n, err := execRows(
			ctx,
			conn,
			"UPDATE "+s.task+" SET unique_key = NULL, key_until = NULL"+
				" WHERE id IN (SELECT value FROM json_each(?)) AND state <> "+strconv.Itoa(keyOnlyState),
			int64SliceJSON(finished),
		)
		if err != nil {
			return 0, err
		}
		released += n
	}
	return int(released), nil
}

// Claim leases up to req.Count queued tasks across req.Grants using two-pass fair allocation.
// Idle polls that find no claimable work return without acquiring the write lock.
func (s *Store) Claim(ctx context.Context, req spi.ClaimRequest) ([]spi.TaskRecord, error) {
	if err := validateClaimGrants(req.Grants); err != nil {
		return nil, err
	}
	if req.Count <= 0 || (req.KnownTypeIDs != nil && len(req.KnownTypeIDs) == 0) {
		return []spi.TaskRecord{}, nil
	}
	var typesArg *string
	if req.KnownTypeIDs != nil {
		encoded := intSetJSON(req.KnownTypeIDs)
		typesArg = &encoded
	}
	hasWork := false
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		hasWork, err = s.anyClaimable(ctx, conn, req, typesArg)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !hasWork {
		return []spi.TaskRecord{}, nil
	}

	var result []spi.TaskRecord
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		picked, err := s.pickForClaim(ctx, conn, req, typesArg, now)
		if err != nil {
			return err
		}
		if len(picked) == 0 {
			result = []spi.TaskRecord{}
			return nil
		}

		byID := make(map[int64]spi.TaskRecord, len(picked))
		var unreadable []int64

		rows, err := conn.QueryContext(
			ctx,
			"UPDATE "+s.task+" SET state = 2, revision = revision + 1, attempts = attempts + 1,"+
				" worker_id = ?1, claimed_at = ?2, state_changed = ?2, lease_until = ?3"+
				" WHERE id IN (SELECT value FROM json_each(?4)) RETURNING "+taskColumns,
			req.RunnerID,
			now,
			now+req.Lease.Milliseconds(),
			int64SliceJSON(picked),
		)
		if err != nil {
			return err
		}
		for rows.Next() {
			rec, err := scanTaskRow(rows)
			if err != nil {
				if unreadableErr, ok := errors.AsType[*spi.UnreadableTaskError](err); ok {
					unreadable = append(unreadable, unreadableErr.TaskID)
					continue
				}
				_ = rows.Close()
				return err
			}
			byID[rec.ID] = rec
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}

		// End leases on unreadable tasks immediately so maintenance reclaims them.
		if len(unreadable) > 0 {
			if _, err := conn.ExecContext(ctx, s.endLeasesSQL, int64SliceJSON(unreadable), req.RunnerID); err != nil {
				return err
			}
		}

		out := make([]spi.TaskRecord, 0, len(byID))
		for _, id := range picked {
			if rec, ok := byID[id]; ok {
				out = append(out, rec)
			}
		}
		result = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func validateClaimGrants(grants []spi.QueueGrant) error {
	if len(grants) == 0 {
		return spi.Validation("grants must not be empty")
	}
	seen := make(map[int]struct{}, len(grants))
	for _, g := range grants {
		if err := g.Validate(); err != nil {
			return err
		}
		if _, dup := seen[g.QueueID]; dup {
			return spi.Validation("duplicate queue grant")
		}
		seen[g.QueueID] = struct{}{}
	}
	return nil
}

func (s *Store) anyClaimable(ctx context.Context, conn *sql.Conn, req spi.ClaimRequest, types *string) (bool, error) {
	queues := make([]int, 0, len(req.Grants))
	for _, g := range req.Grants {
		if g.Share > 0 {
			queues = append(queues, g.QueueID)
		}
	}
	if len(queues) == 0 {
		return false, nil
	}
	query := "SELECT 1 FROM " + s.task +
		" WHERE state = 0 AND queue_id IN (SELECT j.value FROM json_each(?1) j" +
		" WHERE NOT EXISTS (SELECT 1 FROM " + s.queue + " p WHERE p.id = j.value AND p.paused <> 0))" +
		" AND (start_by IS NULL OR start_by > ?2)" + typeFilterSQL(types, 3) + " LIMIT 1"

	var args []any
	if types == nil {
		args = []any{intSliceJSON(queues), s.nowMillis()}
	} else {
		args = []any{intSliceJSON(queues), s.nowMillis(), *types}
	}
	var one int
	err := conn.QueryRowContext(ctx, query, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func typeFilterSQL(types *string, param int) string {
	if types == nil {
		return ""
	}
	return " AND type_id IN (SELECT value FROM json_each(?" + strconv.Itoa(param) + "))"
}

func (s *Store) pickForClaim(
	ctx context.Context,
	conn *sql.Conn,
	req spi.ClaimRequest,
	types *string,
	now int64,
) ([]int64, error) {
	grantQueues := make([]int, len(req.Grants))
	for i, g := range req.Grants {
		grantQueues[i] = g.QueueID
	}
	paused := make(map[int]struct{})
	rows, err := conn.QueryContext(
		ctx,
		"SELECT id FROM "+s.queue+" WHERE paused <> 0 AND id IN (SELECT value FROM json_each(?))",
		intSliceJSON(grantQueues),
	)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		paused[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	pickSQL := "SELECT id FROM " + s.task +
		" WHERE state = 0 AND queue_id = ?1 AND (start_by IS NULL OR start_by > ?2)" +
		typeFilterSQL(types, 5) + " ORDER BY due, id LIMIT ?3 OFFSET ?4"

	var ids []int64
	var filled []spi.QueueGrant
	remaining := req.Count
	for _, g := range req.Grants {
		take := min(g.Share, req.Count)
		if _, isPaused := paused[g.QueueID]; take <= 0 || remaining <= 0 || isPaused {
			continue
		}
		got, err := pickQueue(ctx, conn, pickSQL, g.QueueID, now, min(take, remaining), 0, types, &ids)
		if err != nil {
			return nil, err
		}
		remaining -= got
		if got == take && g.Cap > take {
			filled = append(filled, g)
		}
	}
	for _, g := range filled {
		if remaining <= 0 {
			break
		}
		take := min(g.Share, req.Count)
		got, err := pickQueue(ctx, conn, pickSQL, g.QueueID, now, min(g.Cap-take, remaining), take, types, &ids)
		if err != nil {
			return nil, err
		}
		remaining -= got
	}
	return ids, nil
}

func pickQueue(
	ctx context.Context,
	conn *sql.Conn,
	query string,
	queueID int,
	now int64,
	limit int,
	offset int,
	types *string,
	into *[]int64,
) (int, error) {
	before := len(*into)
	var args []any
	if types == nil {
		args = []any{queueID, now, limit, offset}
	} else {
		args = []any{queueID, now, limit, offset, *types}
	}
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return 0, err
		}
		*into = append(*into, id)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	return len(*into) - before, nil
}

// Renew extends leases for still-owned tasks and reports whether cancellation was requested.
func (s *Store) Renew(ctx context.Context, leases []spi.LeaseRef, lease time.Duration) ([]spi.LeaseStatus, error) {
	if len(leases) == 0 {
		return []spi.LeaseStatus{}, nil
	}
	statuses := make([]spi.LeaseStatus, 0, len(leases))
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		leaseMs := lease.Milliseconds()
		stmt, err := conn.PrepareContext(ctx, s.renewSQL)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, ref := range leases {
			var cancelReq int
			err := stmt.QueryRowContext(ctx, now, leaseMs, ref.ID, ref.Revision).Scan(&cancelReq)
			if errors.Is(err, sql.ErrNoRows) {
				statuses = append(statuses, spi.LeaseStatus{ID: ref.ID, Owned: false, CancelRequested: false})
				continue
			}
			if err != nil {
				return err
			}
			statuses = append(statuses, spi.LeaseStatus{ID: ref.ID, Owned: true, CancelRequested: cancelReq == 1})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return statuses, nil
}

// Ack completes a leased task, optionally keeping the row or payload and applying a schedule effect.
func (s *Store) Ack(
	ctx context.Context,
	id int64,
	revision int,
	keep, keepPayload bool,
	effect *spi.ScheduleEffect,
) (bool, error) {
	var acked bool
	var effectApplied bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		var err error
		acked, err = s.ackStatement(ctx, conn, now, id, revision, keep, keepPayload)
		if err != nil {
			return err
		}
		if acked && effect != nil {
			effectApplied, err = s.applyEffect(ctx, conn, effect)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if effectApplied && effect != nil {
		effect.MarkApplied()
	}
	return acked, nil
}

// AckAll completes each lease in order inside one transaction.
func (s *Store) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	if len(leases) == 0 {
		return []bool{}, nil
	}
	out := make([]bool, 0, len(leases))
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		for _, ref := range leases {
			ok, err := s.ackStatement(ctx, conn, now, ref.ID, ref.Revision, keep, keepPayload)
			if err != nil {
				return err
			}
			out = append(out, ok)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ackStatement(
	ctx context.Context,
	conn *sql.Conn,
	now int64,
	id int64,
	revision int,
	keep, keepPayload bool,
) (bool, error) {
	if keep {
		n, err := execRows(ctx, conn, s.ackKeepSQL, now, id, revision, boolInt(keepPayload))
		return n == 1, err
	}
	n, err := execRows(ctx, conn, s.ackDeleteSQL, id, revision)
	if err != nil || n == 1 {
		return n == 1, err
	}
	n, err = execRows(ctx, conn, s.ackKeyOnlySQL, now, id, revision)
	return n == 1, err
}

// Fail records a task failure, rescheduling it for retry or terminating it as DEAD.
func (s *Store) Fail(
	ctx context.Context,
	id int64,
	revision int,
	failure spi.FailureInfo,
	retryAt *time.Time,
	keepDead bool,
	effect *spi.ScheduleEffect,
) (spi.FailOutcome, error) {
	return s.fail(ctx, false, id, revision, failure, retryAt, keepDead, effect)
}

// FailExpired records a failure only when the task's lease has already expired.
func (s *Store) FailExpired(
	ctx context.Context,
	id int64,
	revision int,
	failure spi.FailureInfo,
	retryAt *time.Time,
	keepDead bool,
	effect *spi.ScheduleEffect,
) (spi.FailOutcome, error) {
	return s.fail(ctx, true, id, revision, failure, retryAt, keepDead, effect)
}

func (s *Store) fail(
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
	var effectApplied bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		outcome, err = s.failLocked(ctx, conn, s.nowMillis(), onlyIfExpired, id, revision, failure, retryAt, keepDead)
		if err != nil {
			return err
		}
		if outcome == spi.FailDead && effect != nil {
			effectApplied, err = s.applyEffect(ctx, conn, effect)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return spi.FailLost, err
	}
	if effectApplied && effect != nil {
		effect.MarkApplied()
	}
	return outcome, nil
}

func (s *Store) failLocked(
	ctx context.Context,
	conn *sql.Conn,
	now int64,
	onlyIfExpired bool,
	id int64,
	revision int,
	failure spi.FailureInfo,
	retryAt *time.Time,
	keepDead bool,
) (spi.FailOutcome, error) {
	var attempts, maxAttempts int
	var rawFailures sql.NullString
	var holdsKeyInt, expiredInt int
	err := conn.QueryRowContext(ctx, s.failLockSQL, now, id, revision).Scan(
		&attempts,
		&maxAttempts,
		&rawFailures,
		&holdsKeyInt,
		&expiredInt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.FailLost, nil
	}
	if err != nil {
		return spi.FailLost, err
	}
	if onlyIfExpired && expiredInt != 1 {
		return spi.FailLost, nil
	}

	dead := retryAt == nil || attempts >= maxAttempts
	if dead && !keepDead {
		if holdsKeyInt == 1 {
			_, err = conn.ExecContext(
				ctx,
				"UPDATE "+s.task+" SET"+toKeyOnlySQL+", revision = revision + 1,"+keyWindowSQL+" WHERE id = ?2",
				now,
				id,
			)
		} else {
			_, err = conn.ExecContext(ctx, "DELETE FROM "+s.task+" WHERE id = ?", id)
		}
		if err != nil {
			return spi.FailLost, err
		}
		return spi.FailDead, nil
	}

	var failures []spi.FailureInfo
	if rawFailures.Valid {
		// Drop corrupted prior failures so an unreadable task can still terminate DEAD.
		if decoded, decodeErr := spi.DecodeFailures(rawFailures.String); decodeErr == nil {
			failures = decoded
		}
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
		_, err = conn.ExecContext(
			ctx,
			"UPDATE "+s.task+" SET state = 4, revision = revision + 1, state_changed = ?1,"+
				" lease_until = NULL, failures = ?3,"+keyReleaseSQL+" WHERE id = ?2",
			now,
			id,
			strArg(encoded),
		)
		if err != nil {
			return spi.FailLost, err
		}
		return spi.FailDead, nil
	}

	_, err = conn.ExecContext(
		ctx,
		"UPDATE "+s.task+" SET state = 1, due = ?3, revision = revision + 1, state_changed = ?1,"+
			" lease_until = NULL, worker_id = NULL, failures = ?4 WHERE id = ?2",
		now,
		id,
		retryAt.UnixMilli(),
		strArg(encoded),
	)
	if err != nil {
		return spi.FailLost, err
	}
	return spi.FailRetried, nil
}

// Reschedule returns a leased task to SCHEDULED at dueAt without consuming an attempt.
func (s *Store) Reschedule(ctx context.Context, id int64, revision int, dueAt time.Time) (bool, error) {
	if err := spi.RequireDue(&dueAt); err != nil {
		return false, err
	}
	var changed bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(ctx, conn, s.rescheduleSQL, s.nowMillis(), id, revision, dueAt.UnixMilli())
		changed = n == 1
		return err
	})
	return changed, err
}

// Unclaim returns a leased task to QUEUED without consuming an attempt.
func (s *Store) Unclaim(ctx context.Context, id int64, revision int) (bool, error) {
	var changed bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(ctx, conn, s.unclaimSQL, s.nowMillis(), id, revision)
		changed = n == 1
		return err
	})
	return changed, err
}

// SaveSteps persists durable step results for a leased task.
func (s *Store) SaveSteps(ctx context.Context, id int64, revision int, steps map[string]spi.StepResult) (bool, error) {
	encoded, err := spi.EncodeSteps(steps)
	if err != nil {
		return false, wrapErr(err)
	}
	var changed bool
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(ctx, conn, s.saveStepsSQL, strArg(encoded), id, revision)
		changed = n == 1
		return err
	})
	return changed, err
}

// Progress updates the progress text of a leased task.
func (s *Store) Progress(ctx context.Context, id int64, revision int, progress *string) (bool, error) {
	var changed bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(ctx, conn, s.progressSQL, strArg(progress), id, revision)
		changed = n == 1
		return err
	})
	return changed, err
}

// FinishCancelled transitions a leased task to CANCELLED.
func (s *Store) FinishCancelled(
	ctx context.Context,
	id int64,
	revision int,
	reason *string,
	keepPayload bool,
	effect *spi.ScheduleEffect,
) (bool, error) {
	return s.finishCancelled(ctx, s.finishCancelledSQL, id, revision, reason, keepPayload, effect)
}

// FinishCancelledExpired transitions an expired leased task to CANCELLED.
func (s *Store) FinishCancelledExpired(
	ctx context.Context,
	id int64,
	revision int,
	reason *string,
	keepPayload bool,
	effect *spi.ScheduleEffect,
) (bool, error) {
	return s.finishCancelled(ctx, s.finishCancelledExpiredSQL, id, revision, reason, keepPayload, effect)
}

func (s *Store) finishCancelled(
	ctx context.Context,
	query string,
	id int64,
	revision int,
	reason *string,
	keepPayload bool,
	effect *spi.ScheduleEffect,
) (bool, error) {
	var changed bool
	var effectApplied bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(ctx, conn, query, s.nowMillis(), id, revision, strArg(reason), boolInt(keepPayload))
		if err != nil {
			return err
		}
		if n != 1 {
			return nil
		}
		changed = true
		if effect != nil {
			effectApplied, err = s.applyEffect(ctx, conn, effect)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if effectApplied && effect != nil {
		effect.MarkApplied()
	}
	return changed, nil
}
