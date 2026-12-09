package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// Promote moves up to limit due SCHEDULED tasks to QUEUED and returns the next remaining due time.
// When no scheduled task is due, Promote does not acquire the write lock.
func (s *Store) Promote(ctx context.Context, limit int) (spi.PromoteResult, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.PromoteResult{}, err
	}
	selectSQL := "SELECT id FROM " + s.task + " WHERE state = 1 AND due <= ? ORDER BY due, id LIMIT ?"

	var hasDue bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var id int64
		err := conn.QueryRowContext(ctx, selectSQL, s.nowMillis(), limit).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasDue = true
		return nil
	})
	if err != nil {
		return spi.PromoteResult{}, err
	}

	var moved int64
	if hasDue {
		err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
			now := s.nowMillis()
			rows, err := conn.QueryContext(ctx, selectSQL, now, limit)
			if err != nil {
				return err
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					_ = rows.Close()
					return err
				}
				ids = append(ids, id)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if len(ids) == 0 {
				return nil
			}
			moved, err = execRows(
				ctx,
				conn,
				"UPDATE "+s.task+" SET state = 0, revision = revision + 1, state_changed = ?1"+
					" WHERE id IN (SELECT value FROM json_each(?2)) AND state = 1",
				now,
				int64SliceJSON(ids),
			)
			return err
		})
		if err != nil {
			return spi.PromoteResult{}, err
		}
	}

	next, err := s.nextDue(ctx)
	if err != nil {
		return spi.PromoteResult{}, err
	}
	return spi.PromoteResult{Moved: int(moved), NextDue: next}, nil
}

func (s *Store) nextDue(ctx context.Context) (*time.Time, error) {
	var due sql.NullInt64
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		err := conn.QueryRowContext(ctx, s.nextDueSQL).Scan(&due)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return nullTimeUTC(due), nil
}

// Reclaim lists up to limit leased tasks whose leases have expired.
func (s *Store) Reclaim(ctx context.Context, limit int) ([]spi.ExpiredLease, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	result := []spi.ExpiredLease{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, s.reclaimSQL, s.nowMillis(), limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item spi.ExpiredLease
			var cancelReq int
			if err := rows.Scan(
				&item.ID,
				&item.Revision,
				&item.Attempts,
				&item.MaxAttempts,
				&item.QueueID,
				&item.TypeID,
				&cancelReq,
			); err != nil {
				return err
			}
			item.CancelRequested = cancelReq == 1
			result = append(result, item)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Purge removes up to limit terminal tasks in state older than retention.
// Tasks whose unique key keep window is still open are converted into key-only rows.
// When nothing qualifies, Purge does not acquire the write lock.
func (s *Store) Purge(ctx context.Context, state spi.TaskState, retention time.Duration, limit int) (int64, error) {
	if err := spi.RequireTerminal(state); err != nil {
		return 0, err
	}
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	// Embedding the validated terminal state code lets SQLite use the _finished partial index.
	selectSQL := "SELECT id, COALESCE(key_until > ?1, 0) FROM " + s.task +
		" WHERE state = " + strconv.Itoa(state.Code()) +
		" AND state_changed <= ?1 - ?2 ORDER BY state_changed, id LIMIT ?3"

	retMs := retention.Milliseconds()
	var hasAny bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var id int64
		var held int
		err := conn.QueryRowContext(ctx, selectSQL, s.nowMillis(), retMs, limit).Scan(&id, &held)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasAny = true
		return nil
	})
	if err != nil || !hasAny {
		return 0, err
	}

	var purged int64
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		rows, err := conn.QueryContext(ctx, selectSQL, now, retMs, limit)
		if err != nil {
			return err
		}
		var gone []int64
		var held []int64
		for rows.Next() {
			var id int64
			var heldFlag int
			if err := rows.Scan(&id, &heldFlag); err != nil {
				_ = rows.Close()
				return err
			}
			if heldFlag == 1 {
				held = append(held, id)
			} else {
				gone = append(gone, id)
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}

		if len(gone) > 0 {
			n, err := execRows(
				ctx,
				conn,
				"DELETE FROM "+s.task+" WHERE id IN (SELECT value FROM json_each(?))",
				int64SliceJSON(gone),
			)
			if err != nil {
				return err
			}
			purged += n
		}
		if len(held) > 0 {
			n, err := execRows(
				ctx,
				conn,
				"UPDATE "+s.task+" SET"+toKeyOnlySQL+", revision = revision + 1"+
					" WHERE id IN (SELECT value FROM json_each(?2))",
				now,
				int64SliceJSON(held),
			)
			if err != nil {
				return err
			}
			purged += n
		}
		return nil
	})
	return purged, err
}

// ReleaseKeys frees up to limit unique keys whose keep window has ended and deletes expired key-only rows.
// When no keys are expired, ReleaseKeys does not acquire the write lock.
func (s *Store) ReleaseKeys(ctx context.Context, limit int) (int, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	selectSQL := "SELECT id, state FROM " + s.task + " WHERE key_until <= ?1 ORDER BY key_until, id LIMIT ?2"

	var hasAny bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var id int64
		var state int
		err := conn.QueryRowContext(ctx, selectSQL, s.nowMillis(), limit).Scan(&id, &state)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasAny = true
		return nil
	})
	if err != nil || !hasAny {
		return 0, err
	}

	var released int
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		released, err = s.releaseSelected(ctx, conn, s.nowMillis(), selectSQL, int64(limit))
		return err
	})
	return released, err
}

// Expire transitions up to limit QUEUED or SCHEDULED tasks past their start_by deadline to EXPIRED.
// When no tasks are past start_by, Expire does not acquire the write lock.
func (s *Store) Expire(ctx context.Context, limit int) ([]spi.ExpiredTask, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	selectSQL := "SELECT id, queue_id, type_id FROM " + s.task +
		" WHERE start_by <= ? AND state < 2 ORDER BY start_by, id LIMIT ?"

	var hasAny bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var id int64
		var qid, tid int
		err := conn.QueryRowContext(ctx, selectSQL, s.nowMillis(), limit).Scan(&id, &qid, &tid)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasAny = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !hasAny {
		return []spi.ExpiredTask{}, nil
	}

	expired := []spi.ExpiredTask{}
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		rows, err := conn.QueryContext(ctx, selectSQL, now, limit)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var item spi.ExpiredTask
			if err := rows.Scan(&item.ID, &item.QueueID, &item.TypeID); err != nil {
				_ = rows.Close()
				return err
			}
			expired = append(expired, item)
			ids = append(ids, item.ID)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(ids) > 0 {
			_, err = conn.ExecContext(
				ctx,
				"UPDATE "+s.task+" SET state = 6, revision = revision + 1, state_changed = ?1,"+keyReleaseSQL+
					" WHERE id IN (SELECT value FROM json_each(?2))",
				now,
				int64SliceJSON(ids),
			)
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return expired, nil
}

// PurgeRunners deletes runners whose last_seen timestamp is older than staleAfter.
// When no stale runners exist, PurgeRunners does not acquire the write lock.
func (s *Store) PurgeRunners(ctx context.Context, staleAfter time.Duration) (int, error) {
	staleSQL := "SELECT 1 FROM " + s.runner + " WHERE last_seen < ? LIMIT 1"
	staleMs := staleAfter.Milliseconds()

	var hasAny bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var one int
		err := conn.QueryRowContext(ctx, staleSQL, s.nowMillis()-staleMs).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasAny = true
		return nil
	})
	if err != nil || !hasAny {
		return 0, err
	}

	var deleted int64
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		deleted, err = execRows(ctx, conn, "DELETE FROM "+s.runner+" WHERE last_seen < ?", s.nowMillis()-staleMs)
		return err
	})
	return int(deleted), err
}
