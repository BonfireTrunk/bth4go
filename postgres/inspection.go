package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
)

const (
	maxCursorMillis = math.MaxInt64 / 1000
	minCursorMillis = math.MinInt64 / 1000
)

func taskColumns(alias string) string {
	return alias + "id, " +
		alias + "revision, " +
		alias + "queue_id, " +
		alias + "type_id, " +
		alias + "payload_version, " +
		alias + "state, " +
		alias + "attempts, " +
		alias + "max_attempts, " +
		alias + "created, " +
		alias + "due, " +
		alias + "state_changed, " +
		alias + "data, " +
		alias + "worker_id, " +
		alias + "lease_until, " +
		alias + "claimed_at, " +
		alias + "account, " +
		alias + "headers::text, " +
		alias + "unique_key, " +
		alias + "key_keep_ms, " +
		alias + "key_until, " +
		alias + "retry_policy, " +
		alias + "schedule_id, " +
		alias + "retry_of, " +
		alias + "start_by, " +
		alias + "max_run_ms, " +
		alias + "cancel_requested_at, " +
		alias + "cancel_reason, " +
		alias + "progress, " +
		alias + "steps::text, " +
		alias + "failures::text"
}

// Task returns the task with id, or nil if absent or converted to a key-only row.
func (s *Store) Task(ctx context.Context, id int64) (*spi.TaskRecord, error) {
	row := s.db.QueryRow(ctx,
		"SELECT "+taskColumns("")+" FROM "+s.task+" WHERE id = $1 AND state < "+strconv.Itoa(keyOnlyState),
		id,
	)
	rec, err := scanTaskRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, wrapErr(err)
	}
	return &rec, nil
}

// IDHighWaterMark returns one past the highest task ID drawn from the sequence, or 1 if none.
func (s *Store) IDHighWaterMark(ctx context.Context) (int64, error) {
	// pg_sequence_last_value only requires USAGE on the sequence (the same privilege nextval needs).
	var last *int64
	if err := s.db.QueryRow(ctx, "SELECT pg_sequence_last_value('"+s.taskIDSeq+"'::regclass)").Scan(&last); err != nil {
		return 0, wrapErr(err)
	}
	if last == nil {
		return 1, nil
	}
	return *last + 1, nil
}

// TaskByKey returns the active task currently holding key, or nil if none or key window expired.
func (s *Store) TaskByKey(ctx context.Context, key string) (*spi.TaskRecord, error) {
	row := s.db.QueryRow(ctx,
		"SELECT "+taskColumns("")+" FROM "+s.task+
			" WHERE unique_key = $1 AND (key_until IS NULL OR key_until > "+nowExpr+")"+
			" AND state < "+strconv.Itoa(keyOnlyState),
		key,
	)
	rec, err := scanTaskRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, wrapErr(err)
	}
	return &rec, nil
}

// HoldsKey reports whether task id (including key-only rows) currently holds unique key.
func (s *Store) HoldsKey(ctx context.Context, id int64, key string) (bool, error) {
	var one int
	err := s.db.QueryRow(ctx,
		"SELECT 1 FROM "+s.task+" WHERE id = $1 AND unique_key = $2"+
			" AND (key_until IS NULL OR key_until > "+nowExpr+")",
		id, key,
	).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, wrapErr(err)
	}
	return true, nil
}

// Counts returns per-queue task counts across all seven task states.
func (s *Store) Counts(ctx context.Context) (map[int]spi.StateCounts, error) {
	result := make(map[int]spi.StateCounts)

	qRows, err := s.db.Query(ctx, "SELECT id FROM "+s.queue)
	if err != nil {
		return nil, wrapErr(err)
	}
	for qRows.Next() {
		var qid int
		if err := qRows.Scan(&qid); err != nil {
			qRows.Close()
			return nil, wrapErr(err)
		}
		result[qid] = spi.StateCounts{}
	}
	if err := qRows.Err(); err != nil {
		qRows.Close()
		return nil, wrapErr(err)
	}
	qRows.Close()

	cRows, err := s.db.Query(ctx,
		"SELECT queue_id, state, count(*) FROM "+s.task+
			" WHERE state BETWEEN 1 AND 6 GROUP BY queue_id, state"+
			" UNION ALL SELECT queue_id, 0, count(*) FROM "+s.task+
			" WHERE state = 0 GROUP BY queue_id",
	)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer cRows.Close()

	for cRows.Next() {
		var qid, stateCode int
		var count int64
		if err := cRows.Scan(&qid, &stateCode, &count); err != nil {
			return nil, wrapErr(err)
		}
		sc := result[qid]
		switch spi.TaskState(stateCode) {
		case spi.StateQueued:
			sc.Queued = count
		case spi.StateScheduled:
			sc.Scheduled = count
		case spi.StateLeased:
			sc.Leased = count
		case spi.StateSucceeded:
			sc.Succeeded = count
		case spi.StateDead:
			sc.Dead = count
		case spi.StateCancelled:
			sc.Cancelled = count
		case spi.StateExpired:
			sc.Expired = count
		}
		result[qid] = sc
	}
	if err := cRows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// QueuedByType returns queued task counts grouped by queue ID and task type ID.
func (s *Store) QueuedByType(ctx context.Context) (map[int]map[int]int64, error) {
	rows, err := s.db.Query(ctx,
		"SELECT queue_id, type_id, count(*) FROM "+s.task+" WHERE state = 0 GROUP BY queue_id, type_id",
	)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make(map[int]map[int]int64)
	for rows.Next() {
		var qid, tid int
		var count int64
		if err := rows.Scan(&qid, &tid, &count); err != nil {
			return nil, wrapErr(err)
		}
		byType := result[qid]
		if byType == nil {
			byType = make(map[int]int64)
			result[qid] = byType
		}
		byType[tid] = count
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// Tasks lists up to limit tasks in state (optionally filtered by queueID) with cursor paging.
func (s *Store) Tasks(ctx context.Context, state spi.TaskState, queueID *int, cursor *string, limit int) (spi.TaskPage, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.TaskPage{}, err
	}
	var pos *cursorPosition
	if cursor != nil {
		p, err := decodeCursor(*cursor)
		if err != nil {
			return spi.TaskPage{}, err
		}
		pos = &p
	}

	byDue := state == spi.StateQueued || state == spi.StateScheduled
	column := "state_changed"
	if byDue {
		column = "due"
	}
	perQueue := queueID == nil && state == spi.StateQueued

	var (
		args   []any
		argIdx = 1
	)
	nextParam := func(v any) string {
		args = append(args, v)
		p := "$" + strconv.Itoa(argIdx)
		argIdx++
		return p
	}

	var b strings.Builder
	if perQueue {
		// Pass queue IDs as an array so PostgreSQL runs one bounded _queued scan per queue.
		b.WriteString("SELECT ")
		b.WriteString(taskColumns("t."))
		b.WriteString(" FROM unnest((SELECT array_agg(id) FROM ")
		b.WriteString(s.queue)
		b.WriteString(")) AS q(id) CROSS JOIN LATERAL (SELECT * FROM ")
		b.WriteString(s.task)
		b.WriteString(" WHERE state = ")
		b.WriteString(strconv.Itoa(state.Code()))
		b.WriteString(" AND queue_id = q.id")
	} else {
		b.WriteString("SELECT ")
		b.WriteString(taskColumns(""))
		b.WriteString(" FROM ")
		b.WriteString(s.task)
		b.WriteString(" WHERE state = ")
		b.WriteString(strconv.Itoa(state.Code()))
		if queueID != nil {
			b.WriteString(" AND queue_id = ")
			b.WriteString(nextParam(*queueID))
		}
	}

	if pos != nil {
		atParam := nextParam(spi.TruncateMillis(pos.at))
		idParam := nextParam(pos.id)
		b.WriteString(" AND (")
		b.WriteString(column)
		b.WriteString(", id) > (")
		b.WriteString(atParam)
		b.WriteString(", ")
		b.WriteString(idParam)
		b.WriteByte(')')
	}

	limitParam := nextParam(int64(limit) + 1)
	b.WriteString(" ORDER BY ")
	b.WriteString(column)
	b.WriteString(", id LIMIT ")
	b.WriteString(limitParam)

	if perQueue {
		b.WriteString(") t ORDER BY t.")
		b.WriteString(column)
		b.WriteString(", t.id LIMIT ")
		b.WriteString(limitParam)
	}

	rows, err := s.db.Query(ctx, b.String(), args...)
	if err != nil {
		return spi.TaskPage{}, wrapErr(err)
	}
	defer rows.Close()

	var listed []listedTask
	for rows.Next() {
		item, err := scanListedTask(rows, byDue)
		if err != nil {
			return spi.TaskPage{}, wrapErr(err)
		}
		listed = append(listed, item)
	}
	if err := rows.Err(); err != nil {
		return spi.TaskPage{}, wrapErr(err)
	}

	pageSize := min(limit, len(listed))
	items := make([]spi.TaskRecord, 0, pageSize)
	for i := range pageSize {
		if listed[i].task != nil {
			items = append(items, *listed[i].task)
		}
	}
	if len(listed) <= limit {
		return spi.TaskPage{Items: items}, nil
	}
	last := listed[pageSize-1]
	next := encodeCursor(last.at, last.id)
	return spi.TaskPage{Items: items, Next: &next}, nil
}

type listedTask struct {
	at   time.Time
	id   int64
	task *spi.TaskRecord
}

type cursorPosition struct {
	at time.Time
	id int64
}

func encodeCursor(sortTime time.Time, id int64) string {
	return strconv.FormatInt(sortTime.UTC().UnixMilli(), 10) + ":" + strconv.FormatInt(id, 10)
}

func decodeCursor(cursor string) (cursorPosition, error) {
	colon := strings.IndexByte(cursor, ':')
	if colon <= 0 {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	millis, err := strconv.ParseInt(cursor[:colon], 10, 64)
	if err != nil || millis > maxCursorMillis || millis < minCursorMillis {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	id, err := strconv.ParseInt(cursor[colon+1:], 10, 64)
	if err != nil {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	return cursorPosition{
		at: time.UnixMilli(millis).UTC(),
		id: id,
	}, nil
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
	created           *time.Time
	due               *time.Time
	stateChanged      *time.Time
	data              *string
	workerID          *int
	leaseUntil        *time.Time
	claimedAt         *time.Time
	account           *string
	headers           *string
	uniqueKey         *string
	keyKeepMs         *int64
	keyUntil          *time.Time
	retryPolicy       *string
	scheduleID        *string
	retryOf           *int64
	startBy           *time.Time
	maxRunMs          *int64
	cancelRequestedAt *time.Time
	cancelReason      *string
	progress          *string
	steps             *string
	failures          *string
}

func scanRawTaskRow(r rowScanner) (rawTaskRow, error) {
	var raw rawTaskRow
	err := r.Scan(
		&raw.id,
		&raw.revision,
		&raw.queueID,
		&raw.typeID,
		&raw.payloadVersion,
		&raw.stateCode,
		&raw.attempts,
		&raw.maxAttempts,
		&raw.created,
		&raw.due,
		&raw.stateChanged,
		&raw.data,
		&raw.workerID,
		&raw.leaseUntil,
		&raw.claimedAt,
		&raw.account,
		&raw.headers,
		&raw.uniqueKey,
		&raw.keyKeepMs,
		&raw.keyUntil,
		&raw.retryPolicy,
		&raw.scheduleID,
		&raw.retryOf,
		&raw.startBy,
		&raw.maxRunMs,
		&raw.cancelRequestedAt,
		&raw.cancelReason,
		&raw.progress,
		&raw.steps,
		&raw.failures,
	)
	return raw, err
}

func decodeRawTaskRow(raw rawTaskRow) (spi.TaskRecord, error) {
	state, err := spi.TaskStateFromCode(raw.stateCode)
	if err != nil {
		return spi.TaskRecord{}, unreadableTaskErr(raw.id, err)
	}
	var headers map[string]string
	if raw.headers != nil {
		headers, err = spi.DecodeHeaders(*raw.headers)
		if err != nil {
			return spi.TaskRecord{}, unreadableTaskErr(raw.id, err)
		}
	}
	var steps map[string]spi.StepResult
	if raw.steps != nil {
		steps, err = spi.DecodeSteps(*raw.steps)
		if err != nil {
			return spi.TaskRecord{}, unreadableTaskErr(raw.id, err)
		}
	}
	var failures []spi.FailureInfo
	if raw.failures != nil {
		failures, err = spi.DecodeFailures(*raw.failures)
		if err != nil {
			return spi.TaskRecord{}, unreadableTaskErr(raw.id, err)
		}
	}
	var keyKeep *time.Duration
	if raw.keyKeepMs != nil {
		d := time.Duration(*raw.keyKeepMs) * time.Millisecond
		keyKeep = &d
	}
	var maxRunTime *time.Duration
	if raw.maxRunMs != nil {
		d := time.Duration(*raw.maxRunMs) * time.Millisecond
		maxRunTime = &d
	}

	return spi.TaskRecord{
		ID:                raw.id,
		Revision:          raw.revision,
		QueueID:           raw.queueID,
		TypeID:            raw.typeID,
		PayloadVersion:    raw.payloadVersion,
		State:             state,
		Attempts:          raw.attempts,
		MaxAttempts:       raw.maxAttempts,
		CreatedAt:         utcPtr(raw.created),
		DueAt:             utcPtr(raw.due),
		StateChangedAt:    utcPtr(raw.stateChanged),
		EncodedPayload:    raw.data,
		RunnerID:          raw.workerID,
		LeaseUntil:        utcPtr(raw.leaseUntil),
		ClaimedAt:         utcPtr(raw.claimedAt),
		Account:           raw.account,
		Headers:           headers,
		UniqueKey:         raw.uniqueKey,
		KeyKeep:           keyKeep,
		KeyUntil:          utcPtr(raw.keyUntil),
		RetryPolicy:       raw.retryPolicy,
		ScheduleID:        raw.scheduleID,
		RetryOf:           raw.retryOf,
		StartBy:           utcPtr(raw.startBy),
		MaxRunTime:        maxRunTime,
		CancelRequestedAt: utcPtr(raw.cancelRequestedAt),
		CancelReason:      raw.cancelReason,
		Progress:          raw.progress,
		Steps:             steps,
		Failures:          failures,
	}, nil
}

func scanTaskRow(r rowScanner) (spi.TaskRecord, error) {
	raw, err := scanRawTaskRow(r)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	return decodeRawTaskRow(raw)
}

func scanListedTask(r rowScanner, byDue bool) (listedTask, error) {
	raw, err := scanRawTaskRow(r)
	if err != nil {
		return listedTask{}, err
	}
	var at time.Time
	if byDue && raw.due != nil {
		at = raw.due.UTC()
	} else if !byDue && raw.stateChanged != nil {
		at = raw.stateChanged.UTC()
	}
	rec, decErr := decodeRawTaskRow(raw)
	if decErr != nil {
		if _, ok := errors.AsType[*spi.UnreadableTaskError](decErr); ok {
			// Unreadable rows are omitted from the page while still advancing the cursor.
			return listedTask{at: at, id: raw.id, task: nil}, nil
		}
		return listedTask{}, decErr
	}
	return listedTask{at: at, id: raw.id, task: &rec}, nil
}

func unreadableTaskErr(id int64, cause error) error {
	return spi.UnreadableTask(id, fmt.Sprintf("task %d has a stored value that cannot be read", id), cause)
}
