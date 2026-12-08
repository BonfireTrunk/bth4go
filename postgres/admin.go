package postgres

import (
	"context"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
)

// Cancel cancels an unstarted task or requests cancellation of a leased task, with an optional ScheduleEffect.
func (s *Store) Cancel(ctx context.Context, id int64, revision int, reason *string, effect *spi.ScheduleEffect) (spi.CancelOutcome, error) {
	if effect == nil {
		return s.cancelStatement(ctx, s.db, id, revision, reason)
	}
	var outcome spi.CancelOutcome
	var applied bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockSchedule(ctx, tx, effect.ScheduleID()); err != nil {
			return err
		}
		var err error
		outcome, err = s.cancelStatement(ctx, tx, id, revision, reason)
		if err != nil {
			return err
		}
		if outcome == spi.CancelCancelled {
			applied, err = s.applyEffect(ctx, tx, effect)
			return err
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if applied {
		effect.MarkApplied()
	}
	return outcome, nil
}

func (s *Store) cancelStatement(ctx context.Context, q querier, id int64, revision int, reason *string) (spi.CancelOutcome, error) {
	sql := "WITH c AS (UPDATE " + s.task +
		" SET state = 5, revision = revision + 1, state_changed = " + nowExpr + ", cancel_requested_at = " + nowExpr + "," +
		" cancel_reason = $3," + keyReleaseSQL +
		" WHERE id = $1 AND revision = $2 AND state IN (0, 1) RETURNING 1)," +
		" r AS (UPDATE " + s.task +
		" SET cancel_requested_at = " + nowExpr + ", cancel_reason = $3" +
		" WHERE id = $1 AND revision = $2 AND state = 2 RETURNING 2)" +
		" SELECT COALESCE((SELECT 1 FROM c), (SELECT 2 FROM r)," +
		" (SELECT CASE WHEN revision <> $2 THEN 3 WHEN state >= 3 THEN 4 ELSE 3 END FROM " + s.task +
		" WHERE id = $1 AND state < " + strconv.Itoa(keyOnlyState) + "), 0)"
	var code int
	if err := q.QueryRow(ctx, sql, id, revision, reason).Scan(&code); err != nil {
		return 0, wrapErr(err)
	}
	switch code {
	case 1:
		return spi.CancelCancelled, nil
	case 2:
		return spi.CancelRequested, nil
	case 3:
		return spi.CancelStale, nil
	case 4:
		return spi.CancelFinished, nil
	default:
		return spi.CancelNotFound, nil
	}
}

// Retry moves a DEAD, CANCELLED, or EXPIRED task back to QUEUED, clearing expired keys and start_by.
func (s *Store) Retry(ctx context.Context, id int64, revision int) (spi.RetryOutcome, error) {
	sql := "WITH u AS (UPDATE " + s.task +
		" SET state = 0, due = " + nowExpr + ", attempts = 0, revision = revision + 1," +
		" state_changed = " + nowExpr + ", worker_id = NULL, lease_until = NULL, cancel_requested_at = NULL," +
		" cancel_reason = NULL," +
		" key_keep_ms = CASE WHEN unique_key IS NULL OR key_until <= " + nowExpr + " THEN NULL ELSE key_keep_ms END," +
		" unique_key = CASE WHEN key_until <= " + nowExpr + " THEN NULL ELSE unique_key END, key_until = NULL," +
		" start_by = NULL WHERE id = $1 AND revision = $2 AND state IN (4, 5, 6) RETURNING 1)" +
		" SELECT COALESCE((SELECT 1 FROM u)," +
		" (SELECT CASE WHEN revision <> $2 THEN 3 WHEN state IN (4, 5, 6) THEN 3 ELSE 2 END FROM " + s.task +
		" WHERE id = $1 AND state < " + strconv.Itoa(keyOnlyState) + "), 0)"
	var code int
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, sql, id, revision).Scan(&code)
	})
	if err != nil {
		return 0, err
	}
	switch code {
	case 1:
		return spi.RetryRetried, nil
	case 2:
		return spi.RetryNotRetryable, nil
	case 3:
		return spi.RetryStale, nil
	default:
		return spi.RetryNotFound, nil
	}
}

// Delete removes a non-leased task matching id and revision, with an optional ScheduleEffect.
func (s *Store) Delete(ctx context.Context, id int64, revision int, effect *spi.ScheduleEffect) (spi.DeleteOutcome, error) {
	if effect == nil {
		return s.deleteStatement(ctx, s.db, id, revision)
	}
	var outcome spi.DeleteOutcome
	var applied bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockSchedule(ctx, tx, effect.ScheduleID()); err != nil {
			return err
		}
		var err error
		outcome, err = s.deleteStatement(ctx, tx, id, revision)
		if err != nil {
			return err
		}
		if outcome == spi.DeleteDeleted {
			applied, err = s.applyEffect(ctx, tx, effect)
			return err
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if applied {
		effect.MarkApplied()
	}
	return outcome, nil
}

func (s *Store) deleteStatement(ctx context.Context, q querier, id int64, revision int) (spi.DeleteOutcome, error) {
	sql := "WITH d AS (DELETE FROM " + s.task +
		" WHERE id = $1 AND revision = $2 AND state NOT IN (2, " + strconv.Itoa(keyOnlyState) + ") RETURNING 1)" +
		" SELECT COALESCE((SELECT 1 FROM d)," +
		" (SELECT CASE WHEN revision <> $2 THEN 3 WHEN state = 2 THEN 4 ELSE 3 END FROM " + s.task +
		" WHERE id = $1 AND state < " + strconv.Itoa(keyOnlyState) + "), 0)"
	var code int
	if err := q.QueryRow(ctx, sql, id, revision).Scan(&code); err != nil {
		return 0, wrapErr(err)
	}
	switch code {
	case 1:
		return spi.DeleteDeleted, nil
	case 3:
		return spi.DeleteStale, nil
	case 4:
		return spi.DeleteLeased, nil
	default:
		return spi.DeleteNotFound, nil
	}
}

// PauseQueue sets the paused flag for queueID.
func (s *Store) PauseQueue(ctx context.Context, queueID int, paused bool) error {
	if _, err := s.db.Exec(ctx, "UPDATE "+s.queue+" SET paused = $1 WHERE id = $2", paused, queueID); err != nil {
		return wrapErr(err)
	}
	return nil
}

// Queues returns all registered queues ordered by ID.
func (s *Store) Queues(ctx context.Context) ([]spi.QueueInfo, error) {
	rows, err := s.db.Query(ctx, "SELECT id, name, paused FROM "+s.queue+" ORDER BY id")
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make([]spi.QueueInfo, 0)
	for rows.Next() {
		var q spi.QueueInfo
		if err := rows.Scan(&q.ID, &q.Name, &q.Paused); err != nil {
			return nil, wrapErr(err)
		}
		result = append(result, q)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// Heartbeat updates or re-inserts a runner's liveness and running-task count.
func (s *Store) Heartbeat(ctx context.Context, runnerID int, label string, queueIDs, typeIDs map[int]struct{}, running int, accepting bool) error {
	_, err := s.db.Exec(ctx,
		"INSERT INTO "+s.runner+
			" (id, label, started_at, last_seen, running, accepting, queue_ids, type_ids)"+
			" VALUES ($1, $2, "+nowExpr+", "+nowExpr+", $3, $4, $5, $6)"+
			" ON CONFLICT (id) DO UPDATE"+
			" SET last_seen = excluded.last_seen, running = excluded.running, accepting = excluded.accepting",
		runnerID,
		label,
		running,
		accepting,
		toSmallIntSlice(queueIDs),
		toSmallIntSlice(typeIDs),
	)
	if err != nil {
		return wrapErr(err)
	}
	return nil
}

// Runners returns all registered runners ordered by ID.
func (s *Store) Runners(ctx context.Context) ([]spi.RunnerRecord, error) {
	rows, err := s.db.Query(ctx,
		"SELECT id, label, started_at, last_seen, running, accepting, queue_ids, type_ids FROM "+s.runner+" ORDER BY id",
	)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make([]spi.RunnerRecord, 0)
	for rows.Next() {
		var (
			rec               spi.RunnerRecord
			startedAt         time.Time
			lastSeen          time.Time
			queueIDs, typeIDs []int16
		)
		if err := rows.Scan(
			&rec.ID,
			&rec.Label,
			&startedAt,
			&lastSeen,
			&rec.Running,
			&rec.Accepting,
			&queueIDs,
			&typeIDs,
		); err != nil {
			return nil, wrapErr(err)
		}
		rec.StartedAt = startedAt.UTC()
		rec.LastSeenAt = lastSeen.UTC()
		rec.QueueIDs = smallIntSliceToSet(queueIDs)
		rec.TypeIDs = smallIntSliceToSet(typeIDs)
		result = append(result, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

func smallIntSliceToSet(ids []int16) map[int]struct{} {
	out := make(map[int]struct{}, len(ids))
	for _, id := range ids {
		out[int(id)] = struct{}{}
	}
	return out
}
