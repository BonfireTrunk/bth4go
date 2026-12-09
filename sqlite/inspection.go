package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// Task returns the stored task record for id, or nil if not found or key-only.
func (s *Store) Task(ctx context.Context, id int64) (*spi.TaskRecord, error) {
	var out *spi.TaskRecord
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		row := conn.QueryRowContext(
			ctx,
			"SELECT "+taskColumns+" FROM "+s.task+" WHERE id = ? AND state < "+strconv.Itoa(keyOnlyState),
			id,
		)
		rec, err := scanTaskRow(row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		out = &rec
		return nil
	})
	return out, err
}

// TaskByKey returns the task currently holding unique key, or nil if free or key-only.
func (s *Store) TaskByKey(ctx context.Context, key string) (*spi.TaskRecord, error) {
	var out *spi.TaskRecord
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		row := conn.QueryRowContext(
			ctx,
			"SELECT "+taskColumns+" FROM "+s.task+
				" WHERE unique_key = ? AND (key_until IS NULL OR key_until > ?) AND state < "+strconv.Itoa(keyOnlyState),
			key,
			s.nowMillis(),
		)
		rec, err := scanTaskRow(row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		out = &rec
		return nil
	})
	return out, err
}

// HoldsKey reports whether task id (including key-only rows) currently holds unique key.
func (s *Store) HoldsKey(ctx context.Context, id int64, key string) (bool, error) {
	var held bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var one int
		err := conn.QueryRowContext(
			ctx,
			"SELECT 1 FROM "+s.task+" WHERE id = ? AND unique_key = ? AND (key_until IS NULL OR key_until > ?)",
			id,
			key,
			s.nowMillis(),
		).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		held = true
		return nil
	})
	return held, err
}

// Counts returns per-queue task counts across all seven lifecycle states.
func (s *Store) Counts(ctx context.Context) (map[int]spi.StateCounts, error) {
	result := make(map[int]spi.StateCounts)
	err := s.snapshot(ctx, func(ctx context.Context, conn *sql.Conn) error {
		qRows, err := conn.QueryContext(ctx, "SELECT id FROM "+s.queue)
		if err != nil {
			return err
		}
		for qRows.Next() {
			var qid int
			if err := qRows.Scan(&qid); err != nil {
				_ = qRows.Close()
				return err
			}
			result[qid] = spi.StateCounts{}
		}
		if err := qRows.Err(); err != nil {
			_ = qRows.Close()
			return err
		}
		if err := qRows.Close(); err != nil {
			return err
		}

		cRows, err := conn.QueryContext(
			ctx,
			"SELECT queue_id, state, count(*) FROM "+s.task+
				" WHERE state < "+strconv.Itoa(keyOnlyState)+" GROUP BY queue_id, state",
		)
		if err != nil {
			return err
		}
		defer cRows.Close()
		for cRows.Next() {
			var qid, state int
			var n int64
			if err := cRows.Scan(&qid, &state, &n); err != nil {
				return err
			}
			counts := result[qid]
			switch spi.TaskState(state) {
			case spi.StateQueued:
				counts.Queued = n
			case spi.StateScheduled:
				counts.Scheduled = n
			case spi.StateLeased:
				counts.Leased = n
			case spi.StateSucceeded:
				counts.Succeeded = n
			case spi.StateDead:
				counts.Dead = n
			case spi.StateCancelled:
				counts.Cancelled = n
			case spi.StateExpired:
				counts.Expired = n
			}
			result[qid] = counts
		}
		return cRows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// QueuedByType returns the count of QUEUED tasks grouped by queue ID and then type ID.
func (s *Store) QueuedByType(ctx context.Context) (map[int]map[int]int64, error) {
	result := make(map[int]map[int]int64)
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			ctx,
			"SELECT queue_id, type_id, count(*) FROM "+s.task+" WHERE state = 0 GROUP BY queue_id, type_id",
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var qid, tid int
			var n int64
			if err := rows.Scan(&qid, &tid, &n); err != nil {
				return err
			}
			byType := result[qid]
			if byType == nil {
				byType = make(map[int]int64)
				result[qid] = byType
			}
			byType[tid] = n
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

type taskPosition struct {
	atMs int64
	id   int64
}

type listedTask struct {
	atMs int64
	id   int64
	task *spi.TaskRecord
}

// Tasks returns one cursor-paged slice of tasks in state, optionally filtered by queueID.
// Unreadable rows are omitted from the page items while still advancing the cursor.
func (s *Store) Tasks(
	ctx context.Context,
	state spi.TaskState,
	queueID *int,
	cursor *string,
	limit int,
) (spi.TaskPage, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.TaskPage{}, err
	}
	var pos *taskPosition
	if cursor != nil {
		decoded, err := decodeCursor(*cursor)
		if err != nil {
			return spi.TaskPage{}, err
		}
		pos = &decoded
	}

	byDue := state == spi.StateQueued || state == spi.StateScheduled
	sortCol := "state_changed"
	if byDue {
		sortCol = "due"
	}
	perQueue := queueID == nil && state == spi.StateQueued

	var query strings.Builder
	query.WriteString("SELECT ")
	if perQueue {
		query.WriteString(sortCol)
		query.WriteString(", id")
	} else {
		query.WriteString(taskColumns)
	}
	query.WriteString(" FROM ")
	query.WriteString(s.task)
	query.WriteString(" WHERE state = ")
	query.WriteString(strconv.Itoa(state.Code()))
	if queueID != nil || perQueue {
		query.WriteString(" AND queue_id = ?")
	}
	if pos != nil {
		query.WriteString(" AND (")
		query.WriteString(sortCol)
		query.WriteString(", id) > (?, ?)")
	}
	query.WriteString(" ORDER BY ")
	query.WriteString(sortCol)
	query.WriteString(", id LIMIT ?")
	sqlQuery := query.String()

	var rowsOut []listedTask
	err := s.snapshot(ctx, func(ctx context.Context, conn *sql.Conn) error {
		if !perQueue {
			rows, err := conn.QueryContext(ctx, sqlQuery, listingArgs(queueID, pos, limit)...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				item, err := scanListedRow(rows, byDue)
				if err != nil {
					return err
				}
				rowsOut = append(rowsOut, item)
			}
			return rows.Err()
		}

		var queues []int
		qRows, err := conn.QueryContext(ctx, "SELECT id FROM "+s.queue+" ORDER BY id")
		if err != nil {
			return err
		}
		for qRows.Next() {
			var qid int
			if err := qRows.Scan(&qid); err != nil {
				_ = qRows.Close()
				return err
			}
			queues = append(queues, qid)
		}
		if err := qRows.Err(); err != nil {
			_ = qRows.Close()
			return err
		}
		if err := qRows.Close(); err != nil {
			return err
		}

		var found []taskPosition
		for _, qid := range queues {
			q := qid
			pRows, err := conn.QueryContext(ctx, sqlQuery, listingArgs(&q, pos, limit)...)
			if err != nil {
				return err
			}
			for pRows.Next() {
				var p taskPosition
				if err := pRows.Scan(&p.atMs, &p.id); err != nil {
					_ = pRows.Close()
					return err
				}
				found = append(found, p)
			}
			if err := pRows.Err(); err != nil {
				_ = pRows.Close()
				return err
			}
			if err := pRows.Close(); err != nil {
				return err
			}
		}

		slices.SortFunc(found, func(a, b taskPosition) int {
			if c := cmp.Compare(a.atMs, b.atMs); c != 0 {
				return c
			}
			return cmp.Compare(a.id, b.id)
		})

		take := min(limit+1, len(found))
		for _, p := range found[:take] {
			if len(rowsOut) < limit {
				row := conn.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM "+s.task+" WHERE id = ?", p.id)
				item, err := scanListedRow(row, byDue)
				if errors.Is(err, sql.ErrNoRows) {
					continue
				}
				if err != nil {
					return err
				}
				rowsOut = append(rowsOut, item)
			} else {
				rowsOut = append(rowsOut, listedTask{atMs: p.atMs, id: p.id})
			}
		}
		return nil
	})
	if err != nil {
		return spi.TaskPage{}, err
	}

	pageLen := min(limit, len(rowsOut))
	page := rowsOut[:pageLen]
	items := make([]spi.TaskRecord, 0, pageLen)
	for _, entry := range page {
		if entry.task != nil {
			items = append(items, *entry.task)
		}
	}
	if len(rowsOut) <= limit {
		return spi.TaskPage{Items: items}, nil
	}
	last := page[len(page)-1]
	next := strconv.FormatInt(last.atMs, 10) + ":" + strconv.FormatInt(last.id, 10)
	return spi.TaskPage{Items: items, Next: &next}, nil
}

func listingArgs(queueID *int, pos *taskPosition, limit int) []any {
	args := make([]any, 0, 4)
	if queueID != nil {
		args = append(args, *queueID)
	}
	if pos != nil {
		args = append(args, pos.atMs, pos.id)
	}
	args = append(args, int64(limit)+1)
	return args
}

func decodeCursor(cursor string) (taskPosition, error) {
	colon := strings.IndexByte(cursor, ':')
	if colon <= 0 {
		return taskPosition{}, spi.Validation("malformed cursor")
	}
	atMs, err := strconv.ParseInt(cursor[:colon], 10, 64)
	if err != nil {
		return taskPosition{}, spi.Validation("malformed cursor")
	}
	id, err := strconv.ParseInt(cursor[colon+1:], 10, 64)
	if err != nil {
		return taskPosition{}, spi.Validation("malformed cursor")
	}
	return taskPosition{atMs: atMs, id: id}, nil
}

// Cancel cancels a QUEUED or SCHEDULED task immediately, or marks a LEASED task for cancellation.
func (s *Store) Cancel(
	ctx context.Context,
	id int64,
	revision int,
	reason *string,
	effect *spi.ScheduleEffect,
) (spi.CancelOutcome, error) {
	var outcome spi.CancelOutcome
	var effectApplied bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		n, err := execRows(
			ctx,
			conn,
			"UPDATE "+s.task+" SET state = 5, revision = revision + 1, state_changed = ?1,"+
				" cancel_requested_at = ?1, cancel_reason = ?4,"+keyReleaseSQL+
				" WHERE id = ?2 AND revision = ?3 AND state IN (0, 1)",
			now,
			id,
			revision,
			strArg(reason),
		)
		if err != nil {
			return err
		}
		if n == 1 {
			if effect != nil {
				effectApplied, err = s.applyEffect(ctx, conn, effect)
				if err != nil {
					return err
				}
			}
			outcome = spi.CancelCancelled
			return nil
		}

		n, err = execRows(
			ctx,
			conn,
			"UPDATE "+s.task+" SET cancel_requested_at = ?1, cancel_reason = ?4"+fenceSQL,
			now,
			id,
			revision,
			strArg(reason),
		)
		if err != nil {
			return err
		}
		if n == 1 {
			outcome = spi.CancelRequested
			return nil
		}

		rev, _, found, err := s.refusedRow(ctx, conn, id)
		if err != nil {
			return err
		}
		if !found {
			outcome = spi.CancelNotFound
			return nil
		}
		if rev != revision {
			outcome = spi.CancelStale
		} else {
			outcome = spi.CancelFinished
		}
		return nil
	})
	if err != nil {
		return spi.CancelNotFound, err
	}
	if effectApplied && effect != nil {
		effect.MarkApplied()
	}
	return outcome, nil
}

func (s *Store) refusedRow(ctx context.Context, conn *sql.Conn, id int64) (int, int, bool, error) {
	var rev, state int
	err := conn.QueryRowContext(
		ctx,
		"SELECT revision, state FROM "+s.task+" WHERE id = ? AND state < "+strconv.Itoa(keyOnlyState),
		id,
	).Scan(&rev, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return rev, state, true, nil
}

// Retry moves a DEAD, CANCELLED, or EXPIRED task back to QUEUED, clearing start_by and expired unique keys.
func (s *Store) Retry(ctx context.Context, id int64, revision int) (spi.RetryOutcome, error) {
	var outcome spi.RetryOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(
			ctx,
			conn,
			"UPDATE "+s.task+" SET state = 0, due = ?1, attempts = 0, revision = revision + 1,"+
				" state_changed = ?1, worker_id = NULL, lease_until = NULL,"+
				" cancel_requested_at = NULL, cancel_reason = NULL,"+
				" key_keep_ms = CASE WHEN unique_key IS NULL OR key_until <= ?1 THEN NULL ELSE key_keep_ms END,"+
				" unique_key = CASE WHEN key_until <= ?1 THEN NULL ELSE unique_key END,"+
				" key_until = NULL, start_by = NULL"+
				" WHERE id = ?2 AND revision = ?3 AND state IN (4, 5, 6)",
			s.nowMillis(),
			id,
			revision,
		)
		if err != nil {
			return err
		}
		if n == 1 {
			outcome = spi.RetryRetried
			return nil
		}
		rev, _, found, err := s.refusedRow(ctx, conn, id)
		if err != nil {
			return err
		}
		if !found {
			outcome = spi.RetryNotFound
			return nil
		}
		if rev != revision {
			outcome = spi.RetryStale
		} else {
			outcome = spi.RetryNotRetryable
		}
		return nil
	})
	return outcome, err
}

// Delete removes a non-leased task matching id and revision and optionally applies a schedule effect.
func (s *Store) Delete(ctx context.Context, id int64, revision int, effect *spi.ScheduleEffect) (spi.DeleteOutcome, error) {
	var outcome spi.DeleteOutcome
	var effectApplied bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(
			ctx,
			conn,
			"DELETE FROM "+s.task+" WHERE id = ? AND revision = ? AND state NOT IN (2, "+strconv.Itoa(keyOnlyState)+")",
			id,
			revision,
		)
		if err != nil {
			return err
		}
		if n != 1 {
			rev, _, found, err := s.refusedRow(ctx, conn, id)
			if err != nil {
				return err
			}
			if !found {
				outcome = spi.DeleteNotFound
				return nil
			}
			if rev != revision {
				outcome = spi.DeleteStale
			} else {
				outcome = spi.DeleteLeased
			}
			return nil
		}
		if effect != nil {
			effectApplied, err = s.applyEffect(ctx, conn, effect)
			if err != nil {
				return err
			}
		}
		outcome = spi.DeleteDeleted
		return nil
	})
	if err != nil {
		return spi.DeleteNotFound, err
	}
	if effectApplied && effect != nil {
		effect.MarkApplied()
	}
	return outcome, nil
}

// PauseQueue sets the paused flag for queueID.
func (s *Store) PauseQueue(ctx context.Context, queueID int, paused bool) error {
	return s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, "UPDATE "+s.queue+" SET paused = ? WHERE id = ?", boolInt(paused), queueID)
		return err
	})
}

// Queues lists all registered queues ordered by ID.
func (s *Store) Queues(ctx context.Context) ([]spi.QueueInfo, error) {
	result := []spi.QueueInfo{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, "SELECT id, name, paused FROM "+s.queue+" ORDER BY id")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var info spi.QueueInfo
			var paused int
			if err := rows.Scan(&info.ID, &info.Name, &paused); err != nil {
				return err
			}
			info.Paused = paused != 0
			result = append(result, info)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Heartbeat upserts a runner's liveness and running count.
func (s *Store) Heartbeat(
	ctx context.Context,
	runnerID int,
	label string,
	queueIDs, typeIDs map[int]struct{},
	running int,
	accepting bool,
) error {
	queues := intSetJSON(queueIDs)
	types := intSetJSON(typeIDs)
	return s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(
			ctx,
			"INSERT INTO "+s.runner+
				" (id, label, started_at, last_seen, running, accepting, queue_ids, type_ids)"+
				" VALUES (?1, ?2, ?3, ?3, ?4, ?5, ?6, ?7) ON CONFLICT (id) DO UPDATE"+
				" SET last_seen = excluded.last_seen, running = excluded.running,"+
				" accepting = excluded.accepting",
			runnerID,
			label,
			s.nowMillis(),
			running,
			boolInt(accepting),
			queues,
			types,
		)
		return err
	})
}

// Runners lists all registered runners ordered by ID.
func (s *Store) Runners(ctx context.Context) ([]spi.RunnerRecord, error) {
	result := []spi.RunnerRecord{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			ctx,
			"SELECT id, label, started_at, last_seen, running, accepting, queue_ids, type_ids FROM "+s.runner+" ORDER BY id",
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				id         int
				label      string
				startedMs  int64
				lastSeenMs int64
				running    int
				accepting  int
				queuesRaw  string
				typesRaw   string
			)
			if err := rows.Scan(&id, &label, &startedMs, &lastSeenMs, &running, &accepting, &queuesRaw, &typesRaw); err != nil {
				return err
			}
			qIDs, err := parseIntSet(queuesRaw)
			if err != nil {
				return err
			}
			tIDs, err := parseIntSet(typesRaw)
			if err != nil {
				return err
			}
			result = append(result, spi.RunnerRecord{
				ID:         id,
				Label:      label,
				StartedAt:  time.UnixMilli(startedMs).UTC(),
				LastSeenAt: time.UnixMilli(lastSeenMs).UTC(),
				Running:    running,
				Accepting:  accepting != 0,
				QueueIDs:   qIDs,
				TypeIDs:    tIDs,
			})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

type rawTaskRow struct {
	id                int64
	revision          int
	queueID           int
	typeID            int
	payloadVersion    int
	stateCode         int
	attempts          int
	maxAttempts       int
	createdMs         sql.NullInt64
	dueMs             sql.NullInt64
	stateChangedMs    sql.NullInt64
	data              sql.NullString
	workerID          sql.NullInt64
	leaseUntilMs      sql.NullInt64
	claimedAtMs       sql.NullInt64
	account           sql.NullString
	headers           sql.NullString
	uniqueKey         sql.NullString
	keyKeepMs         sql.NullInt64
	keyUntilMs        sql.NullInt64
	retryPolicy       sql.NullString
	scheduleID        sql.NullString
	retryOf           sql.NullInt64
	startByMs         sql.NullInt64
	maxRunMs          sql.NullInt64
	cancelRequestedMs sql.NullInt64
	cancelReason      sql.NullString
	progress          sql.NullString
	steps             sql.NullString
	failures          sql.NullString
}

func scanRawTask(scanner rowScanner) (rawTaskRow, error) {
	var r rawTaskRow
	err := scanner.Scan(
		&r.id,
		&r.revision,
		&r.queueID,
		&r.typeID,
		&r.payloadVersion,
		&r.stateCode,
		&r.attempts,
		&r.maxAttempts,
		&r.createdMs,
		&r.dueMs,
		&r.stateChangedMs,
		&r.data,
		&r.workerID,
		&r.leaseUntilMs,
		&r.claimedAtMs,
		&r.account,
		&r.headers,
		&r.uniqueKey,
		&r.keyKeepMs,
		&r.keyUntilMs,
		&r.retryPolicy,
		&r.scheduleID,
		&r.retryOf,
		&r.startByMs,
		&r.maxRunMs,
		&r.cancelRequestedMs,
		&r.cancelReason,
		&r.progress,
		&r.steps,
		&r.failures,
	)
	return r, err
}

func (r rawTaskRow) decode() (spi.TaskRecord, error) {
	state, err := spi.TaskStateFromCode(r.stateCode)
	if err != nil {
		return spi.TaskRecord{}, unreadableTask(r.id, err)
	}
	var headers map[string]string
	if r.headers.Valid {
		headers, err = spi.DecodeHeaders(r.headers.String)
		if err != nil {
			return spi.TaskRecord{}, unreadableTask(r.id, err)
		}
	}
	var steps map[string]spi.StepResult
	if r.steps.Valid {
		steps, err = spi.DecodeSteps(r.steps.String)
		if err != nil {
			return spi.TaskRecord{}, unreadableTask(r.id, err)
		}
	}
	var failures []spi.FailureInfo
	if r.failures.Valid {
		failures, err = spi.DecodeFailures(r.failures.String)
		if err != nil {
			return spi.TaskRecord{}, unreadableTask(r.id, err)
		}
	}
	return spi.TaskRecord{
		ID:                r.id,
		Revision:          r.revision,
		QueueID:           r.queueID,
		TypeID:            r.typeID,
		PayloadVersion:    r.payloadVersion,
		State:             state,
		Attempts:          r.attempts,
		MaxAttempts:       r.maxAttempts,
		CreatedAt:         nullTimeUTC(r.createdMs),
		DueAt:             nullTimeUTC(r.dueMs),
		StateChangedAt:    nullTimeUTC(r.stateChangedMs),
		EncodedPayload:    nullString(r.data),
		RunnerID:          nullInt(r.workerID),
		LeaseUntil:        nullTimeUTC(r.leaseUntilMs),
		ClaimedAt:         nullTimeUTC(r.claimedAtMs),
		Account:           nullString(r.account),
		Headers:           headers,
		UniqueKey:         nullString(r.uniqueKey),
		KeyKeep:           nullDuration(r.keyKeepMs),
		KeyUntil:          nullTimeUTC(r.keyUntilMs),
		RetryPolicy:       nullString(r.retryPolicy),
		ScheduleID:        nullString(r.scheduleID),
		RetryOf:           nullInt64(r.retryOf),
		StartBy:           nullTimeUTC(r.startByMs),
		MaxRunTime:        nullDuration(r.maxRunMs),
		CancelRequestedAt: nullTimeUTC(r.cancelRequestedMs),
		CancelReason:      nullString(r.cancelReason),
		Progress:          nullString(r.progress),
		Steps:             steps,
		Failures:          failures,
	}, nil
}

func unreadableTask(id int64, cause error) error {
	return spi.UnreadableTask(id, fmt.Sprintf("task %d has a stored value that cannot be read", id), cause)
}

func scanTaskRow(scanner rowScanner) (spi.TaskRecord, error) {
	raw, err := scanRawTask(scanner)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	return raw.decode()
}

func scanListedRow(scanner rowScanner, byDue bool) (listedTask, error) {
	raw, err := scanRawTask(scanner)
	if err != nil {
		return listedTask{}, err
	}
	atMs := raw.stateChangedMs.Int64
	if byDue {
		atMs = raw.dueMs.Int64
	}
	rec, err := raw.decode()
	if err != nil {
		if _, ok := errors.AsType[*spi.UnreadableTaskError](err); ok {
			return listedTask{atMs: atMs, id: raw.id}, nil
		}
		return listedTask{}, err
	}
	return listedTask{atMs: atMs, id: raw.id, task: &rec}, nil
}
