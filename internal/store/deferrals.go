package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// TurnDeferral records why a QUEUED turn was withheld from admission along with
// the last non-secret observation for operator inspection.
type TurnDeferral struct {
	TurnID          string
	Reason          string
	Detail          string
	ObservedAt      time.Time
	ObservationJSON string
}

// RecordTurnDeferral persists the latest admission deferral for a QUEUED turn.
// Non-QUEUED turns are ignored so late diagnostics never attach to active work.
func (s *Store) RecordTurnDeferral(ctx context.Context, d TurnDeferral) error {
	if d.TurnID == "" || d.Reason == "" {
		return errors.New("turn deferral requires turn ID and reason")
	}
	return s.WithWriteTx(ctx, func(tx *Tx) error {
		var status string
		err := tx.sql.QueryRowContext(ctx, `SELECT status FROM turns WHERE id = ?`, d.TurnID).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) || status != "QUEUED" {
			return nil
		}
		if err != nil {
			return fmt.Errorf("check turn status for deferral: %w", err)
		}
		_, err = tx.sql.ExecContext(ctx, `INSERT INTO turn_deferrals
			(turn_id, reason, detail, observed_at, observation_json)
			VALUES (?, ?, ?, ?, NULLIF(?, ''))
			ON CONFLICT(turn_id) DO UPDATE SET
				reason = excluded.reason,
				detail = excluded.detail,
				observed_at = excluded.observed_at,
				observation_json = excluded.observation_json`,
			d.TurnID, d.Reason, d.Detail, timestamp(d.ObservedAt), d.ObservationJSON)
		if err != nil {
			return fmt.Errorf("record turn deferral: %w", err)
		}
		return nil
	})
}

// TurnDeferral returns the recorded deferral for turnID, or sql.ErrNoRows.
func (s *Store) TurnDeferral(ctx context.Context, turnID string) (TurnDeferral, error) {
	var d TurnDeferral
	var observedAt string
	err := s.db.QueryRowContext(ctx, `SELECT turn_id, reason, detail, observed_at, COALESCE(observation_json, '')
		FROM turn_deferrals WHERE turn_id = ?`, turnID).
		Scan(&d.TurnID, &d.Reason, &d.Detail, &observedAt, &d.ObservationJSON)
	if err != nil {
		return TurnDeferral{}, err
	}
	d.ObservedAt, err = parseRequiredTimestamp(observedAt)
	if err != nil {
		return TurnDeferral{}, err
	}
	return d, nil
}

// RecordSchedulerObservation saves a small non-secret JSON snapshot for operator inspection.
func (s *Store) RecordSchedulerObservation(ctx context.Context, key, valueJSON string, now time.Time) error {
	if key == "" || valueJSON == "" {
		return errors.New("scheduler observation requires key and JSON value")
	}
	return s.WithWriteTx(ctx, func(tx *Tx) error {
		_, err := tx.sql.ExecContext(ctx, `INSERT INTO scheduler_state (key, value_json, updated_at)
			VALUES (?, ?, ?)
			ON CONFLICT(key) DO UPDATE SET
				value_json = excluded.value_json,
				updated_at = excluded.updated_at`,
			key, valueJSON, timestamp(now))
		return err
	})
}

// SchedulerObservation reads a saved non-secret observation snapshot, or sql.ErrNoRows.
func (s *Store) SchedulerObservation(ctx context.Context, key string) (string, time.Time, error) {
	var valueJSON, updatedAt string
	err := s.db.QueryRowContext(ctx, `SELECT value_json, updated_at FROM scheduler_state WHERE key = ?`, key).
		Scan(&valueJSON, &updatedAt)
	if err != nil {
		return "", time.Time{}, err
	}
	ts, err := parseRequiredTimestamp(updatedAt)
	if err != nil {
		return "", time.Time{}, err
	}
	return valueJSON, ts, nil
}
