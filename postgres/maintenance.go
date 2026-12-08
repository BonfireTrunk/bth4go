package postgres

import (
	"context"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// Promote moves up to limit due SCHEDULED tasks to QUEUED and reports the earliest remaining due time.
func (s *Store) Promote(ctx context.Context, limit int) (spi.PromoteResult, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.PromoteResult{}, err
	}
	tag, err := s.db.Exec(ctx, s.promoteSQL, limit)
	if err != nil {
		return spi.PromoteResult{}, wrapErr(err)
	}
	var nextDue *time.Time
	if err := s.db.QueryRow(ctx, s.nextDueSQL).Scan(&nextDue); err != nil {
		return spi.PromoteResult{}, wrapErr(err)
	}
	return spi.PromoteResult{
		Moved:   int(tag.RowsAffected()),
		NextDue: utcPtr(nextDue),
	}, nil
}

// Reclaim returns up to limit leased tasks whose lease has expired.
func (s *Store) Reclaim(ctx context.Context, limit int) ([]spi.ExpiredLease, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(ctx, s.reclaimSQL, limit)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make([]spi.ExpiredLease, 0)
	for rows.Next() {
		var lease spi.ExpiredLease
		if err := rows.Scan(
			&lease.ID,
			&lease.Revision,
			&lease.Attempts,
			&lease.MaxAttempts,
			&lease.QueueID,
			&lease.TypeID,
			&lease.CancelRequested,
		); err != nil {
			return nil, wrapErr(err)
		}
		result = append(result, lease)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// Purge removes up to limit terminal tasks in state older than retention, preserving key-only rows
// while their unique key keep windows remain open.
func (s *Store) Purge(ctx context.Context, state spi.TaskState, retention time.Duration, limit int) (int64, error) {
	if err := spi.RequireTerminal(state); err != nil {
		return 0, err
	}
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	// Literal state code allows PostgreSQL to use the _finished partial index.
	sql := "WITH x AS (SELECT id, COALESCE(key_until > " + nowExpr + ", false) AS held FROM " + s.task +
		" WHERE state = " + strconv.Itoa(state.Code()) +
		" AND state_changed <= " + nowExpr + " - $1 * interval '1 millisecond'" +
		" ORDER BY state_changed LIMIT $2 FOR UPDATE SKIP LOCKED)," +
		" d AS (DELETE FROM " + s.task + " t USING x WHERE t.id = x.id AND NOT x.held RETURNING 1)," +
		" k AS (UPDATE " + s.task + " t SET" + toKeyOnlySQL + ", revision = t.revision + 1 FROM x" +
		" WHERE t.id = x.id AND x.held RETURNING 1)" +
		" SELECT (SELECT count(*) FROM d) + (SELECT count(*) FROM k)"
	var purged int64
	if err := s.db.QueryRow(ctx, sql, retention.Milliseconds(), limit).Scan(&purged); err != nil {
		return 0, wrapErr(err)
	}
	return purged, nil
}

// ReleaseKeys releases up to limit unique keys whose keep windows have elapsed, deleting key-only rows.
func (s *Store) ReleaseKeys(ctx context.Context, limit int) (int, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	var released int64
	if err := s.db.QueryRow(ctx, s.releaseKeysSQL, limit).Scan(&released); err != nil {
		return 0, wrapErr(err)
	}
	return int(released), nil
}

// Expire transitions up to limit unstarted tasks whose start_by deadline has elapsed to EXPIRED.
func (s *Store) Expire(ctx context.Context, limit int) ([]spi.ExpiredTask, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	sql := "WITH x AS (SELECT id FROM " + s.task +
		" WHERE start_by <= " + nowExpr + " AND state < 2 ORDER BY start_by, id LIMIT $1 FOR UPDATE SKIP LOCKED)" +
		" UPDATE " + s.task + " t SET state = 6, revision = t.revision + 1, state_changed = " + nowExpr + "," +
		keyReleaseSQL + " FROM x WHERE t.id = x.id RETURNING t.id, t.queue_id, t.type_id"
	rows, err := s.db.Query(ctx, sql, limit)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	expired := make([]spi.ExpiredTask, 0)
	for rows.Next() {
		var task spi.ExpiredTask
		if err := rows.Scan(&task.ID, &task.QueueID, &task.TypeID); err != nil {
			return nil, wrapErr(err)
		}
		expired = append(expired, task)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return expired, nil
}

// PurgeRunners deletes registered runners whose last heartbeat is older than staleAfter.
func (s *Store) PurgeRunners(ctx context.Context, staleAfter time.Duration) (int, error) {
	tag, err := s.db.Exec(ctx,
		"DELETE FROM "+s.runner+" WHERE last_seen < "+nowExpr+" - $1 * interval '1 millisecond'",
		staleAfter.Milliseconds(),
	)
	if err != nil {
		return 0, wrapErr(err)
	}
	return int(tag.RowsAffected()), nil
}
