package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

type scheduleRow struct {
	definition   spi.StoredSchedule
	nextFireAt   time.Time
	occurrenceID *int64
	triggered    bool
}

// PutSchedule creates or updates a recurring schedule definition while preserving operator pause state.
func (s *Store) PutSchedule(
	ctx context.Context,
	def spi.StoredSchedule,
	nextFireAt, keepUntil time.Time,
) (spi.PutScheduleResult, error) {
	nextFire := spi.TruncateMillis(nextFireAt)
	var result spi.PutScheduleResult
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		old, found, err := s.readScheduleByID(ctx, conn, def.ScheduleID)
		if err != nil {
			return err
		}
		if !found {
			rev, err := s.nextValue(ctx, conn, nextScheduleRev, 1)
			if err != nil {
				return err
			}
			if _, err := conn.ExecContext(
				ctx,
				"INSERT INTO "+s.schedule+
					" (id, type_id, payload_version, queue_id, account, cron, zone, misfire,"+
					" catch_up_max, fixed_delay_ms, overlap_skip, data, max_attempts, max_run_ms,"+
					" paused, rev, occurrence_id, next_fire, triggered)"+
					" VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, 0)",
				def.ScheduleID,
				def.TypeID,
				def.PayloadVersion,
				def.QueueID,
				strArg(def.Account),
				strArg(def.Cron),
				strArg(def.Zone),
				strArg(def.Misfire),
				def.CatchUpMaxFires,
				durationMillisPtr(def.FixedDelay),
				boolInt(def.OverlapSkip),
				strArg(def.EncodedPayload),
				def.MaxAttempts,
				durationMillisPtr(def.MaxRunTime),
				boolInt(def.Paused),
				rev,
				nextFire.UnixMilli(),
			); err != nil {
				return err
			}
			result = spi.PutScheduleResult{Outcome: spi.PutScheduleCreated, NextFireAt: nextFire}
			return nil
		}

		stored := old.definition
		sameTiming := stored.SameTiming(def)
		occurrenceRunning := false
		if old.occurrenceID != nil {
			var one int
			err := conn.QueryRowContext(
				ctx,
				"SELECT 1 FROM "+s.task+" WHERE id = ? AND state < 3",
				*old.occurrenceID,
			).Scan(&one)
			if err == nil {
				occurrenceRunning = true
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		keepFire := sameTiming && (occurrenceRunning || !old.nextFireAt.After(keepUntil))
		sameDefinition := stored.EqualDefinition(def)
		if sameDefinition && keepFire && (old.occurrenceID == nil || occurrenceRunning) {
			result = spi.PutScheduleResult{Outcome: spi.PutScheduleUnchanged, NextFireAt: old.nextFireAt}
			return nil
		}

		fire := nextFire
		if keepFire {
			fire = old.nextFireAt
		}
		rev, err := s.nextValue(ctx, conn, nextScheduleRev, 1)
		if err != nil {
			return err
		}
		var occArg any
		if sameTiming && occurrenceRunning && old.occurrenceID != nil {
			occArg = *old.occurrenceID
		}
		if _, err := conn.ExecContext(
			ctx,
			"UPDATE "+s.schedule+" SET type_id = ?, payload_version = ?, queue_id = ?, account = ?,"+
				" cron = ?, zone = ?, misfire = ?, catch_up_max = ?, fixed_delay_ms = ?,"+
				" overlap_skip = ?, data = ?, max_attempts = ?, max_run_ms = ?, rev = ?,"+
				" occurrence_id = ?, next_fire = ?, triggered = ? WHERE id = ?",
			def.TypeID,
			def.PayloadVersion,
			def.QueueID,
			strArg(def.Account),
			strArg(def.Cron),
			strArg(def.Zone),
			strArg(def.Misfire),
			def.CatchUpMaxFires,
			durationMillisPtr(def.FixedDelay),
			boolInt(def.OverlapSkip),
			strArg(def.EncodedPayload),
			def.MaxAttempts,
			durationMillisPtr(def.MaxRunTime),
			rev,
			occArg,
			fire.UnixMilli(),
			boolInt(keepFire && old.triggered),
			def.ScheduleID,
		); err != nil {
			return err
		}
		result = spi.PutScheduleResult{Outcome: spi.PutScheduleChanged, NextFireAt: fire}
		return nil
	})
	return result, err
}

// DeleteSchedule removes a recurring schedule when expectedRevision matches (or is nil).
func (s *Store) DeleteSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		refused, err := s.scheduleRefusal(ctx, conn, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM "+s.schedule+" WHERE id = ?", scheduleID); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	return outcome, err
}

func (s *Store) scheduleRefusal(
	ctx context.Context,
	conn *sql.Conn,
	scheduleID string,
	expectedRevision *int64,
) (*spi.ScheduleOutcome, error) {
	var rev int64
	err := conn.QueryRowContext(ctx, "SELECT rev FROM "+s.schedule+" WHERE id = ?", scheduleID).Scan(&rev)
	if errors.Is(err, sql.ErrNoRows) {
		o := spi.ScheduleNotFound
		return &o, nil
	}
	if err != nil {
		return nil, err
	}
	if expectedRevision != nil && *expectedRevision != rev {
		o := spi.ScheduleStale
		return &o, nil
	}
	return nil, nil
}

// NextFireTimes returns every schedule ID mapped to its stored next fire instant.
func (s *Store) NextFireTimes(ctx context.Context) (map[string]time.Time, error) {
	result := make(map[string]time.Time)
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, "SELECT id, next_fire FROM "+s.schedule)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			var nextMs int64
			if err := rows.Scan(&id, &nextMs); err != nil {
				return err
			}
			result[id] = time.UnixMilli(nextMs).UTC()
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// DueSchedules returns up to limit unpaused schedules whose next fire time is at or before upTo.
func (s *Store) DueSchedules(ctx context.Context, upTo time.Time, limit int) ([]spi.DueSchedule, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	result := []spi.DueSchedule{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			ctx,
			"SELECT "+scheduleColumns+" FROM "+s.schedule+
				" WHERE paused = 0 AND next_fire <= ? ORDER BY next_fire, id LIMIT ?",
			upTo.UnixMilli(),
			limit,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row, err := scanScheduleRow(rows)
			if err != nil {
				return err
			}
			result = append(result, spi.DueSchedule{
				ScheduleID: row.definition.ScheduleID,
				FireAt:     row.nextFireAt,
				Definition: row.definition,
				Triggered:  row.triggered,
			})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// CommitSchedule advances due to nextFireAt and atomically stores occurrence when its unique key is free.
func (s *Store) CommitSchedule(
	ctx context.Context,
	due spi.DueSchedule,
	nextFireAt time.Time,
	occurrence spi.TaskRecord,
) (spi.CommitOutcome, error) {
	if err := spi.RequireKey(occurrence.UniqueKey); err != nil {
		return spi.CommitNotCommitted, err
	}
	headers, err := spi.EncodeHeaders(occurrence.Headers)
	if err != nil {
		return spi.CommitNotCommitted, wrapErr(err)
	}
	fixedDelay := due.Definition.IsFixedDelay()

	var outcome spi.CommitOutcome
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		if occurrence.UniqueKey != nil {
			if err := s.releaseExpiredKeys(ctx, conn, now, []string{*occurrence.UniqueKey}); err != nil {
				return err
			}
		}
		var one int
		err := conn.QueryRowContext(ctx, "SELECT 1 FROM "+s.task+" WHERE id = ?", occurrence.ID).Scan(&one)
		if err == nil {
			outcome = spi.CommitNotCommitted
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		updated, err := execRows(
			ctx,
			conn,
			"UPDATE "+s.schedule+" SET next_fire = ?, triggered = 0"+
				" WHERE id = ? AND rev = ? AND next_fire = ? AND paused = 0",
			nextFireAt.UnixMilli(),
			due.ScheduleID,
			due.Definition.Revision,
			due.FireAt.UnixMilli(),
		)
		if err != nil {
			return err
		}
		if updated != 1 {
			outcome = spi.CommitNotCommitted
			return nil
		}

		created := now
		if occurrence.CreatedAt != nil {
			created = occurrence.CreatedAt.UnixMilli()
		}
		schedID := due.ScheduleID
		if occurrence.ScheduleID != nil {
			schedID = *occurrence.ScheduleID
		}
		var keyKeep any
		if occurrence.UniqueKey != nil && occurrence.KeyKeep != nil {
			keyKeep = occurrence.KeyKeep.Milliseconds()
		}

		inserted, err := execRows(
			ctx,
			conn,
			s.commitInsertSQL,
			occurrence.ID,
			occurrence.Revision,
			occurrence.QueueID,
			occurrence.TypeID,
			occurrence.PayloadVersion,
			occurrence.MaxAttempts,
			created,
			due.FireAt.UnixMilli(),
			now,
			strArg(occurrence.EncodedPayload),
			strArg(occurrence.Account),
			strArg(headers),
			strArg(occurrence.RetryPolicy),
			schedID,
			strArg(occurrence.UniqueKey),
			keyKeep,
			epochMillisPtr(occurrence.StartBy),
			durationMillisPtr(occurrence.MaxRunTime),
			int64Arg(occurrence.RetryOf),
		)
		if err != nil {
			return err
		}
		stored := inserted == 1

		if fixedDelay {
			setOcc, err := execRows(
				ctx,
				conn,
				"UPDATE "+s.schedule+" SET occurrence_id = ? WHERE id = ?"+
					" AND EXISTS (SELECT 1 FROM "+s.task+" WHERE id = ?)",
				occurrence.ID,
				due.ScheduleID,
				occurrence.ID,
			)
			if err != nil {
				return err
			}
			if setOcc == 1 {
				outcome = spi.CommitStored
				return nil
			}
			if occurrence.UniqueKey != nil {
				if _, err := conn.ExecContext(
					ctx,
					"UPDATE "+s.schedule+" SET occurrence_id = (SELECT t.id FROM "+s.task+
						" t WHERE t.unique_key = ? AND t.schedule_id = ? AND t.state < 3 LIMIT 1)"+
						" WHERE id = ? AND occurrence_id IS NULL",
					*occurrence.UniqueKey,
					due.ScheduleID,
					due.ScheduleID,
				); err != nil {
					return err
				}
			}
		}

		if stored {
			outcome = spi.CommitStored
		} else {
			outcome = spi.CommitSkipped
		}
		return nil
	})
	return outcome, err
}

// Schedules lists up to limit schedules ordered by ID after afterID (if non-nil).
func (s *Store) Schedules(ctx context.Context, afterID *string, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	result := []spi.ScheduleEntry{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var rows *sql.Rows
		var err error
		base := "SELECT " + scheduleColumns + " FROM " + s.schedule
		if afterID == nil {
			rows, err = conn.QueryContext(ctx, base+" ORDER BY id LIMIT ?", limit)
		} else {
			rows, err = conn.QueryContext(ctx, base+" WHERE id > ? ORDER BY id LIMIT ?", *afterID, limit)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row, err := scanScheduleRow(rows)
			if err != nil {
				return err
			}
			result = append(result, spi.ScheduleEntry{Definition: row.definition, NextFireAt: row.nextFireAt})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// UpcomingSchedules returns up to limit unpaused schedules ordered by next fire time and ID.
func (s *Store) UpcomingSchedules(ctx context.Context, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	result := []spi.ScheduleEntry{}
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			ctx,
			"SELECT "+scheduleColumns+" FROM "+s.schedule+" WHERE paused = 0 ORDER BY next_fire, id LIMIT ?",
			limit,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row, err := scanScheduleRow(rows)
			if err != nil {
				return err
			}
			result = append(result, spi.ScheduleEntry{Definition: row.definition, NextFireAt: row.nextFireAt})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Schedule returns the schedule entry for scheduleID, or nil if not found.
func (s *Store) Schedule(ctx context.Context, scheduleID string) (*spi.ScheduleEntry, error) {
	var entry *spi.ScheduleEntry
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		row, found, err := s.readScheduleByID(ctx, conn, scheduleID)
		if err != nil || !found {
			return err
		}
		e := spi.ScheduleEntry{Definition: row.definition, NextFireAt: row.nextFireAt}
		entry = &e
		return nil
	})
	return entry, err
}

// PauseSchedule pauses scheduleID when expectedRevision matches (or is nil).
func (s *Store) PauseSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		refused, err := s.scheduleRefusal(ctx, conn, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		if _, err := conn.ExecContext(ctx, "UPDATE "+s.schedule+" SET paused = 1 WHERE id = ?", scheduleID); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	return outcome, err
}

// ResumeSchedule unpauses scheduleID when expectedRevision matches, optionally replacing nextFireAt.
func (s *Store) ResumeSchedule(
	ctx context.Context,
	scheduleID string,
	expectedRevision *int64,
	nextFireAt *time.Time,
) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		refused, err := s.scheduleRefusal(ctx, conn, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		replacesFire := false
		if nextFireAt != nil {
			var one int
			err := conn.QueryRowContext(
				ctx,
				"SELECT 1 FROM "+s.schedule+" s WHERE s.id = ? AND s.paused <> 0"+
					" AND NOT EXISTS (SELECT 1 FROM "+s.task+" o WHERE o.id = s.occurrence_id AND o.state < 3)",
				scheduleID,
			).Scan(&one)
			if err == nil {
				replacesFire = true
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		if replacesFire {
			rev, err := s.nextValue(ctx, conn, nextScheduleRev, 1)
			if err != nil {
				return err
			}
			if _, err := conn.ExecContext(
				ctx,
				"UPDATE "+s.schedule+" SET paused = 0, next_fire = ?, triggered = 0, rev = ? WHERE id = ?",
				nextFireAt.UnixMilli(),
				rev,
				scheduleID,
			); err != nil {
				return err
			}
		} else {
			if _, err := conn.ExecContext(
				ctx,
				"UPDATE "+s.schedule+" SET paused = 0 WHERE id = ? AND paused <> 0",
				scheduleID,
			); err != nil {
				return err
			}
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	return outcome, err
}

// TriggerSchedule schedules an immediate or explicit fireAt for scheduleID when expectedRevision matches.
func (s *Store) TriggerSchedule(
	ctx context.Context,
	scheduleID string,
	expectedRevision *int64,
	fireAt time.Time,
) (spi.ScheduleOutcome, error) {
	var outcome spi.ScheduleOutcome
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		refused, err := s.scheduleRefusal(ctx, conn, scheduleID, expectedRevision)
		if err != nil {
			return err
		}
		if refused != nil {
			outcome = *refused
			return nil
		}
		rev, err := s.nextValue(ctx, conn, nextScheduleRev, 1)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(
			ctx,
			"UPDATE "+s.schedule+" SET next_fire = ?, triggered = 1, rev = ?, occurrence_id = NULL WHERE id = ?",
			fireAt.UnixMilli(),
			rev,
			scheduleID,
		); err != nil {
			return err
		}
		outcome = spi.ScheduleApplied
		return nil
	})
	return outcome, err
}

// SetNextFire updates a schedule's next fire time when revision, expectedFire, and unpaused state match.
func (s *Store) SetNextFire(
	ctx context.Context,
	scheduleID string,
	revision int64,
	expectedFire, nextFireAt time.Time,
) (bool, error) {
	var changed bool
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		n, err := execRows(
			ctx,
			conn,
			"UPDATE "+s.schedule+" SET next_fire = ?, triggered = 0"+
				" WHERE id = ? AND rev = ? AND next_fire = ? AND paused = 0",
			nextFireAt.UnixMilli(),
			scheduleID,
			revision,
			expectedFire.UnixMilli(),
		)
		changed = n == 1
		return err
	})
	return changed, err
}

func (s *Store) applyEffect(ctx context.Context, conn *sql.Conn, effect *spi.ScheduleEffect) (bool, error) {
	var n int64
	var err error
	if effect.IsPause() {
		n, err = execRows(
			ctx,
			conn,
			"UPDATE "+s.schedule+" SET paused = 1, occurrence_id = NULL WHERE id = ? AND occurrence_id = ?",
			effect.ScheduleID(),
			effect.OccurrenceID(),
		)
	} else {
		nextFire := effect.NextFireAt()
		n, err = execRows(
			ctx,
			conn,
			"UPDATE "+s.schedule+" SET next_fire = ?, triggered = 0, occurrence_id = NULL WHERE id = ? AND occurrence_id = ?",
			nextFire.UnixMilli(),
			effect.ScheduleID(),
			effect.OccurrenceID(),
		)
	}
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Store) readScheduleByID(ctx context.Context, conn *sql.Conn, scheduleID string) (scheduleRow, bool, error) {
	row := conn.QueryRowContext(ctx, "SELECT "+scheduleColumns+" FROM "+s.schedule+" WHERE id = ?", scheduleID)
	parsed, err := scanScheduleRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return scheduleRow{}, false, nil
	}
	if err != nil {
		return scheduleRow{}, false, err
	}
	return parsed, true, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanScheduleRow(scanner rowScanner) (scheduleRow, error) {
	var (
		id             string
		typeID         int
		payloadVersion int
		queueID        int
		account        sql.NullString
		cron           sql.NullString
		zone           sql.NullString
		misfire        sql.NullString
		catchUpMax     sql.NullInt64
		fixedDelayMs   sql.NullInt64
		overlapSkip    int
		data           sql.NullString
		maxAttempts    int
		maxRunMs       sql.NullInt64
		paused         int
		rev            int64
		nextFireMs     int64
		occurrenceID   sql.NullInt64
		triggered      int
	)
	if err := scanner.Scan(
		&id,
		&typeID,
		&payloadVersion,
		&queueID,
		&account,
		&cron,
		&zone,
		&misfire,
		&catchUpMax,
		&fixedDelayMs,
		&overlapSkip,
		&data,
		&maxAttempts,
		&maxRunMs,
		&paused,
		&rev,
		&nextFireMs,
		&occurrenceID,
		&triggered,
	); err != nil {
		return scheduleRow{}, err
	}
	def := spi.StoredSchedule{
		ScheduleID:      id,
		TypeID:          typeID,
		PayloadVersion:  payloadVersion,
		QueueID:         queueID,
		Account:         nullString(account),
		Cron:            nullString(cron),
		Zone:            nullString(zone),
		Misfire:         nullString(misfire),
		CatchUpMaxFires: int(catchUpMax.Int64),
		FixedDelay:      nullDuration(fixedDelayMs),
		OverlapSkip:     overlapSkip != 0,
		EncodedPayload:  nullString(data),
		MaxAttempts:     maxAttempts,
		MaxRunTime:      nullDuration(maxRunMs),
		Paused:          paused != 0,
		Revision:        rev,
	}
	return scheduleRow{
		definition:   def,
		nextFireAt:   time.UnixMilli(nextFireMs).UTC(),
		occurrenceID: nullInt64(occurrenceID),
		triggered:    triggered != 0,
	}, nil
}
