package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
)

const scheduleColumns = "id, type_id, payload_version, queue_id, account, cron, zone, misfire, catch_up_max," +
	" fixed_delay_ms, overlap_skip, data, max_attempts, max_run_ms, paused, rev, next_fire"

// PutSchedule creates or updates a recurring schedule definition atomically.
func (s *Store) PutSchedule(ctx context.Context, def spi.StoredSchedule, nextFireAt, keepUntil time.Time) (spi.PutScheduleResult, error) {
	maxRunMs, err := durationInt32MillisPtr(def.MaxRunTime)
	if err != nil {
		return spi.PutScheduleResult{}, err
	}
	var result spi.PutScheduleResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		// Lock the row in its own statement before upserting so the in-flight occurrence check
		// sees a snapshot taken after any concurrent commit holding the schedule row.
		for range settleRounds {
			locked, err := s.lockSchedule(ctx, tx, def.ScheduleID)
			if err != nil {
				return err
			}
			if locked {
				result, err = s.replaceSchedule(ctx, tx, def, nextFireAt, keepUntil, maxRunMs)
				return err
			}
			var storedNext time.Time
			err = tx.QueryRow(ctx, s.createScheduleSQL, scheduleArgs(def, nextFireAt, maxRunMs)...).Scan(&storedNext)
			if err == nil {
				result = spi.PutScheduleResult{
					Outcome:    spi.PutScheduleCreated,
					NextFireAt: storedNext.UTC(),
				}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		return spi.StoreErrorf("putSchedule did not settle for schedule %s", def.ScheduleID)
	})
	if err != nil {
		return spi.PutScheduleResult{}, err
	}
	return result, nil
}

func scheduleArgs(def spi.StoredSchedule, nextFireAt time.Time, maxRunMs *int32) []any {
	return []any{
		def.ScheduleID,
		def.TypeID,
		def.PayloadVersion,
		def.QueueID,
		def.Account,
		def.Cron,
		def.Zone,
		def.Misfire,
		def.CatchUpMaxFires,
		durationMillisPtr(def.FixedDelay),
		def.OverlapSkip,
		def.EncodedPayload,
		def.MaxAttempts,
		maxRunMs,
		def.Paused,
		spi.TruncateMillis(nextFireAt),
	}
}

func (s *Store) replaceSchedule(
	ctx context.Context,
	tx pgx.Tx,
	def spi.StoredSchedule,
	nextFireAt time.Time,
	keepUntil time.Time,
	maxRunMs *int32,
) (spi.PutScheduleResult, error) {
	args := append(scheduleArgs(def, nextFireAt, maxRunMs), spi.TruncateMillis(keepUntil))
	var created bool
	var storedNext time.Time
	err := tx.QueryRow(ctx, s.putScheduleSQL, args...).Scan(&created, &storedNext)
	if err == nil {
		outcome := spi.PutScheduleChanged
		if created {
			outcome = spi.PutScheduleCreated
		}
		return spi.PutScheduleResult{
			Outcome:    outcome,
			NextFireAt: storedNext.UTC(),
		}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return spi.PutScheduleResult{}, err
	}
	// The row is locked by this transaction, so reading next_fire returns the kept fire time.
	if err := tx.QueryRow(ctx, "SELECT next_fire FROM "+s.schedule+" WHERE id = $1", def.ScheduleID).Scan(&storedNext); err != nil {
		return spi.PutScheduleResult{}, err
	}
	return spi.PutScheduleResult{
		Outcome:    spi.PutScheduleUnchanged,
		NextFireAt: storedNext.UTC(),
	}, nil
}

// Takes the schedule row before any task row so concurrent schedule commits and task endings
// acquire locks in the same order.
func (s *Store) lockSchedule(ctx context.Context, tx pgx.Tx, scheduleID string) (bool, error) {
	_, found, err := s.lockedRevision(ctx, tx, scheduleID)
	return found, err
}

func (s *Store) lockedRevision(ctx context.Context, tx pgx.Tx, scheduleID string) (int64, bool, error) {
	var rev int64
	err := tx.QueryRow(ctx, "SELECT rev FROM "+s.schedule+" WHERE id = $1 FOR UPDATE", scheduleID).Scan(&rev)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return rev, true, nil
}

func (s *Store) scheduleRefusal(ctx context.Context, tx pgx.Tx, scheduleID string, expectedRevision *int64) (*spi.ScheduleOutcome, error) {
	rev, found, err := s.lockedRevision(ctx, tx, scheduleID)
	if err != nil {
		return nil, err
	}
	if !found {
		out := spi.ScheduleNotFound
		return &out, nil
	}
	if expectedRevision != nil && *expectedRevision != rev {
		out := spi.ScheduleStale
		return &out, nil
	}
	return nil, nil
}

func (s *Store) applyEffect(ctx context.Context, tx pgx.Tx, effect *spi.ScheduleEffect) (bool, error) {
	if effect.IsPause() {
		return s.execAffectedOne(ctx, tx,
			"UPDATE "+s.schedule+" SET paused = true, occurrence_id = NULL WHERE id = $1 AND occurrence_id = $2",
			effect.ScheduleID(), effect.OccurrenceID(),
		)
	}
	return s.execAffectedOne(ctx, tx,
		"UPDATE "+s.schedule+" SET next_fire = $1, triggered = false, occurrence_id = NULL WHERE id = $2 AND occurrence_id = $3",
		spi.TruncateMillis(*effect.NextFireAt()), effect.ScheduleID(), effect.OccurrenceID(),
	)
}

// DeleteSchedule removes a recurring schedule definition if it matches expectedRevision.
func (s *Store) DeleteSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		refused, err := s.scheduleRefusal(ctx, tx, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := tx.Exec(ctx, "DELETE FROM "+s.schedule+" WHERE id = $1", scheduleID); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outcome, nil
}

// NextFireTimes returns every stored schedule ID mapped to its next fire time.
func (s *Store) NextFireTimes(ctx context.Context) (map[string]time.Time, error) {
	rows, err := s.db.Query(ctx, "SELECT id, next_fire FROM "+s.schedule)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make(map[string]time.Time)
	for rows.Next() {
		var id string
		var nextFire time.Time
		if err := rows.Scan(&id, &nextFire); err != nil {
			return nil, wrapErr(err)
		}
		result[id] = nextFire.UTC()
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// DueSchedules returns up to limit unpaused schedules whose next fire time is at or before upTo.
func (s *Store) DueSchedules(ctx context.Context, upTo time.Time, limit int) ([]spi.DueSchedule, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(ctx, s.dueScheduleSQL, spi.TruncateMillis(upTo), limit)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make([]spi.DueSchedule, 0)
	for rows.Next() {
		due, err := scanDueSchedule(rows)
		if err != nil {
			return nil, wrapErr(err)
		}
		result = append(result, due)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}

// CommitSchedule advances due to nextFireAt and stores occurrence atomically.
func (s *Store) CommitSchedule(ctx context.Context, due spi.DueSchedule, nextFireAt time.Time, occurrence spi.TaskRecord) (spi.CommitOutcome, error) {
	if err := spi.RequireKey(occurrence.UniqueKey); err != nil {
		return spi.CommitNotCommitted, err
	}
	encodedHeaders, err := spi.EncodeHeaders(occurrence.Headers)
	if err != nil {
		return spi.CommitNotCommitted, wrapErr(err)
	}
	maxRunMs, err := durationInt32MillisPtr(occurrence.MaxRunTime)
	if err != nil {
		return spi.CommitNotCommitted, err
	}

	releaseFirst := false
	for range settleRounds {
		if err := ctx.Err(); err != nil {
			return spi.CommitNotCommitted, wrapErr(err)
		}
		outcome, retry, nextReleaseFirst, err := s.commitScheduleAttempt(
			ctx, due, nextFireAt, occurrence, encodedHeaders, maxRunMs, releaseFirst,
		)
		if err != nil {
			return spi.CommitNotCommitted, wrapErr(err)
		}
		if !retry {
			return outcome, nil
		}
		releaseFirst = nextReleaseFirst
	}
	return spi.CommitNotCommitted, spi.StoreErrorf("commitSchedule did not settle for schedule %s", due.ScheduleID)
}

func (s *Store) commitScheduleAttempt(
	ctx context.Context,
	due spi.DueSchedule,
	nextFireAt time.Time,
	o spi.TaskRecord,
	encodedHeaders *string,
	maxRunMs *int32,
	releaseFirst bool,
) (spi.CommitOutcome, bool, bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return spi.CommitNotCommitted, false, false, err
	}
	var finished bool
	defer func() {
		if !finished {
			_ = rollbackTx(ctx, tx)
		}
	}()

	rollbackAndReturn := func(outcome spi.CommitOutcome, retry, nextRelease bool, retErr error) (spi.CommitOutcome, bool, bool, error) {
		finished = true
		if rbErr := rollbackTx(ctx, tx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			if retErr != nil {
				return spi.CommitNotCommitted, false, false, errors.Join(retErr, rbErr)
			}
			return spi.CommitNotCommitted, false, false, rbErr
		}
		return outcome, retry, nextRelease, retErr
	}

	if o.UniqueKey != nil {
		// Lock the schedule row before any key holder row to match every other schedule write.
		if _, err := tx.Exec(ctx, "SELECT 1 FROM "+s.schedule+" WHERE id = $1 FOR UPDATE", due.ScheduleID); err != nil {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
		}
		if releaseFirst {
			if err := s.releaseExpiredKeys(ctx, tx, []spi.TaskRecord{o}); err != nil {
				return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
			}
		}
	}

	schedID := due.ScheduleID
	if o.ScheduleID != nil {
		schedID = *o.ScheduleID
	}
	var keyKeepMs *int64
	if o.UniqueKey != nil && o.KeyKeep != nil {
		ms := o.KeyKeep.Milliseconds()
		keyKeepMs = &ms
	}

	var advCount, insCount int64
	err = tx.QueryRow(ctx, s.commitScheduleSQL,
		spi.TruncateMillis(nextFireAt),
		due.ScheduleID,
		due.Definition.Revision,
		spi.TruncateMillis(due.FireAt),
		o.ID,
		o.Revision,
		o.QueueID,
		o.TypeID,
		o.PayloadVersion,
		o.MaxAttempts,
		spi.TruncateMillisPtr(o.CreatedAt),
		spi.TruncateMillis(due.FireAt),
		o.EncodedPayload,
		o.Account,
		encodedHeaders,
		o.RetryPolicy,
		schedID,
		o.UniqueKey,
		keyKeepMs,
		spi.TruncateMillisPtr(o.StartBy),
		maxRunMs,
		o.RetryOf,
	).Scan(&advCount, &insCount)
	if err != nil {
		return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
	}
	if advCount != 1 {
		return rollbackAndReturn(spi.CommitNotCommitted, false, false, nil)
	}

	stored := insCount != 0
	if !stored {
		if o.UniqueKey == nil {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, nil)
		}
		exists, err := s.taskExists(ctx, tx, o.ID)
		if err != nil {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
		}
		if exists {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, nil)
		}
		holderExpired, hasHolder, err := s.keyHolderExpired(ctx, tx, *o.UniqueKey)
		if err != nil {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
		}
		if !hasHolder {
			// Conflicting row vanished before we could tell ID vs key conflict; undo and retry.
			return rollbackAndReturn(spi.CommitNotCommitted, true, releaseFirst, nil)
		}
		if !releaseFirst && holderExpired {
			// Key is held only by an expired key window; undo, release with lock order, and retry.
			return rollbackAndReturn(spi.CommitNotCommitted, true, true, nil)
		}
	}

	if due.Definition.IsFixedDelay() {
		tag, err := tx.Exec(ctx,
			"UPDATE "+s.schedule+" SET occurrence_id = $1 WHERE id = $2"+
				" AND EXISTS (SELECT 1 FROM "+s.task+" WHERE id = $1)",
			o.ID, due.ScheduleID,
		)
		if err != nil {
			return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
		}
		if tag.RowsAffected() == 1 {
			finished = true
			if err := tx.Commit(ctx); err != nil {
				return spi.CommitNotCommitted, false, false, err
			}
			return spi.CommitStored, false, false, nil
		}
		if o.UniqueKey != nil {
			if _, err := tx.Exec(ctx,
				"UPDATE "+s.schedule+" SET occurrence_id ="+
					" (SELECT t.id FROM "+s.task+" t WHERE t.unique_key = $1 AND t.schedule_id = $2 AND t.state < 3 LIMIT 1)"+
					" WHERE id = $2 AND occurrence_id IS NULL",
				*o.UniqueKey, due.ScheduleID,
			); err != nil {
				return rollbackAndReturn(spi.CommitNotCommitted, false, false, err)
			}
		}
	}

	finished = true
	if err := tx.Commit(ctx); err != nil {
		return spi.CommitNotCommitted, false, false, err
	}
	if stored {
		return spi.CommitStored, false, false, nil
	}
	return spi.CommitSkipped, false, false, nil
}

func (s *Store) keyHolderExpired(ctx context.Context, tx pgx.Tx, key string) (bool, bool, error) {
	var expired bool
	err := tx.QueryRow(ctx,
		"SELECT COALESCE(key_until <= "+nowExpr+", false) FROM "+s.task+" WHERE unique_key = $1",
		key,
	).Scan(&expired)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return expired, true, nil
}

func (s *Store) taskExists(ctx context.Context, tx pgx.Tx, id int64) (bool, error) {
	var one int
	err := tx.QueryRow(ctx, "SELECT 1 FROM "+s.task+" WHERE id = $1", id).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Schedules returns up to limit schedules ordered by C-collation ID, optionally after afterID.
func (s *Store) Schedules(ctx context.Context, afterID *string, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	var (
		rows pgx.Rows
		err  error
	)
	if afterID == nil {
		rows, err = s.db.Query(ctx,
			`SELECT `+scheduleColumns+` FROM `+s.schedule+` ORDER BY id COLLATE "C" LIMIT $1`,
			limit,
		)
	} else {
		rows, err = s.db.Query(ctx,
			`SELECT `+scheduleColumns+` FROM `+s.schedule+` WHERE id COLLATE "C" > $1 ORDER BY id COLLATE "C" LIMIT $2`,
			*afterID, limit,
		)
	}
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()
	return collectScheduleEntries(rows)
}

// UpcomingSchedules returns up to limit unpaused schedules ordered by next fire time then ID.
func (s *Store) UpcomingSchedules(ctx context.Context, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(ctx,
		`SELECT `+scheduleColumns+` FROM `+s.schedule+` WHERE NOT paused ORDER BY next_fire, id COLLATE "C" LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()
	return collectScheduleEntries(rows)
}

// Schedule returns the schedule entry for scheduleID, or nil if absent.
func (s *Store) Schedule(ctx context.Context, scheduleID string) (*spi.ScheduleEntry, error) {
	row := s.db.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM "+s.schedule+" WHERE id = $1", scheduleID)
	entry, err := scanScheduleEntry(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, wrapErr(err)
	}
	return &entry, nil
}

// PauseSchedule marks scheduleID paused if it matches expectedRevision.
func (s *Store) PauseSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		refused, err := s.scheduleRefusal(ctx, tx, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := tx.Exec(ctx, "UPDATE "+s.schedule+" SET paused = true WHERE id = $1", scheduleID); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outcome, nil
}

// ResumeSchedule unpauses scheduleID if paused and matching expectedRevision, optionally updating nextFireAt.
func (s *Store) ResumeSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, nextFireAt *time.Time) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	occRunning := s.occurrenceRunningSQL()
	sql := "UPDATE " + s.schedule + " SET paused = false," +
		" next_fire = CASE WHEN " + occRunning + " THEN next_fire" +
		" ELSE COALESCE($1::timestamptz, next_fire) END," +
		" triggered = triggered AND ($1::timestamptz IS NULL OR " + occRunning + ")," +
		" rev = CASE WHEN $1::timestamptz IS NULL OR " + occRunning + " THEN rev" +
		" ELSE nextval('" + s.scheduleSeq + "') END" +
		" WHERE id = $2 AND paused"
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		refused, err := s.scheduleRefusal(ctx, tx, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := tx.Exec(ctx, sql, spi.TruncateMillisPtr(nextFireAt), scheduleID); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outcome, nil
}

// TriggerSchedule schedules an immediate fire at fireAt, advancing the schedule revision.
func (s *Store) TriggerSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, fireAt time.Time) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		refused, err := s.scheduleRefusal(ctx, tx, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := tx.Exec(ctx,
			"UPDATE "+s.schedule+" SET next_fire = $1, triggered = true,"+
				" rev = nextval('"+s.scheduleSeq+"'), occurrence_id = NULL WHERE id = $2",
			spi.TruncateMillis(fireAt), scheduleID,
		); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outcome, nil
}

// SetNextFire updates next_fire when scheduleID is unpaused and matches revision and expectedFire.
func (s *Store) SetNextFire(ctx context.Context, scheduleID string, revision int64, expectedFire, nextFireAt time.Time) (bool, error) {
	return s.execAffectedOne(ctx, s.db,
		"UPDATE "+s.schedule+" SET next_fire = $1, triggered = false"+
			" WHERE id = $2 AND rev = $3 AND next_fire = $4 AND NOT paused",
		spi.TruncateMillis(nextFireAt),
		scheduleID,
		revision,
		spi.TruncateMillis(expectedFire),
	)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanScheduleEntry(r rowScanner) (spi.ScheduleEntry, error) {
	var (
		def          spi.StoredSchedule
		catchUpMax   *int
		fixedDelayMs *int64
		maxRunMs     *int64
		nextFire     time.Time
	)
	err := r.Scan(
		&def.ScheduleID,
		&def.TypeID,
		&def.PayloadVersion,
		&def.QueueID,
		&def.Account,
		&def.Cron,
		&def.Zone,
		&def.Misfire,
		&catchUpMax,
		&fixedDelayMs,
		&def.OverlapSkip,
		&def.EncodedPayload,
		&def.MaxAttempts,
		&maxRunMs,
		&def.Paused,
		&def.Revision,
		&nextFire,
	)
	if err != nil {
		return spi.ScheduleEntry{}, err
	}
	if catchUpMax != nil {
		def.CatchUpMaxFires = *catchUpMax
	}
	if fixedDelayMs != nil {
		d := time.Duration(*fixedDelayMs) * time.Millisecond
		def.FixedDelay = &d
	}
	if maxRunMs != nil {
		d := time.Duration(*maxRunMs) * time.Millisecond
		def.MaxRunTime = &d
	}
	return spi.ScheduleEntry{
		Definition: def,
		NextFireAt: nextFire.UTC(),
	}, nil
}

func scanDueSchedule(r rowScanner) (spi.DueSchedule, error) {
	var (
		def          spi.StoredSchedule
		catchUpMax   *int
		fixedDelayMs *int64
		maxRunMs     *int64
		nextFire     time.Time
		triggered    bool
	)
	err := r.Scan(
		&def.ScheduleID,
		&def.TypeID,
		&def.PayloadVersion,
		&def.QueueID,
		&def.Account,
		&def.Cron,
		&def.Zone,
		&def.Misfire,
		&catchUpMax,
		&fixedDelayMs,
		&def.OverlapSkip,
		&def.EncodedPayload,
		&def.MaxAttempts,
		&maxRunMs,
		&def.Paused,
		&def.Revision,
		&nextFire,
		&triggered,
	)
	if err != nil {
		return spi.DueSchedule{}, err
	}
	if catchUpMax != nil {
		def.CatchUpMaxFires = *catchUpMax
	}
	if fixedDelayMs != nil {
		d := time.Duration(*fixedDelayMs) * time.Millisecond
		def.FixedDelay = &d
	}
	if maxRunMs != nil {
		d := time.Duration(*maxRunMs) * time.Millisecond
		def.MaxRunTime = &d
	}
	return spi.DueSchedule{
		ScheduleID: def.ScheduleID,
		FireAt:     nextFire.UTC(),
		Definition: def,
		Triggered:  triggered,
	}, nil
}

func collectScheduleEntries(rows pgx.Rows) ([]spi.ScheduleEntry, error) {
	result := make([]spi.ScheduleEntry, 0)
	for rows.Next() {
		entry, err := scanScheduleEntry(rows)
		if err != nil {
			return nil, wrapErr(err)
		}
		result = append(result, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}
