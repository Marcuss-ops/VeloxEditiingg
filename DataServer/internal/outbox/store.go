// Package outbox store — transactional outbox writer/claimer on SQLite.
//
// The store is intentionally minimal: producers call Insert, dispatchers
// call Claim/MarkProcessed/MarkFailed/ExtendLock. Polling/retries live in
// the dispatcher package; this package is concurrency-safe (SQLite writes
// are serialized by the storage engine).
package outbox

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Store is the database adapter for outbox events.
type Store struct {
	DB    *sql.DB
	IDGen func() string // optional; defaults to 16-byte random hex
	NowFn func() time.Time
}

// NewStore builds a Store backed by an *sql.DB.
func NewStore(db *sql.DB) *Store {
	return &Store{DB: db}
}

func (s *Store) now() time.Time {
	if s.NowFn != nil {
		return s.NowFn()
	}
	return time.Now().UTC()
}

func (s *Store) newID() string {
	if s.IDGen != nil {
		return s.IDGen()
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("ev-%d", time.Now().UnixNano())
	}
	return "ev-" + hex.EncodeToString(b[:])
}

// newFenceToken returns a fresh claim token. It is intentionally independent
// from the dispatcher identity: every Claim gets a new token so a reclaimed
// event invalidates all writes from the previous owner.
func (s *Store) newFenceToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("fence-%d", time.Now().UnixNano())
	}
	return "fence-" + hex.EncodeToString(b[:])
}

// Insert writes a new event with status=PENDING.
//
// Producers may be guarded by a transaction with their state-change
// writes (`txn` parameter); callers in the FactoryApp pass a *sql.Tx
// for atomic write-then-enqueue. nil uses the implicit *sql.DB connection.
func (s *Store) Insert(ctx context.Context, txn Executor, p InsertParams) (string, error) {
	if p.EventType == "" || p.AggregateType == "" || p.AggregateID == "" {
		return "", ErrInvalidEvent
	}
	if isAuditOnlyEventType(EventType(p.EventType)) {
		return "", fmt.Errorf("outbox: audit-only event %q must use InsertAuditTx", p.EventType)
	}
	if len(p.Payload) == 0 {
		p.Payload = []byte("{}")
	}
	if !json.Valid(p.Payload) {
		return "", fmt.Errorf("outbox: payload is not valid JSON")
	}
	avail := p.AvailableAt
	if avail.IsZero() {
		avail = s.now()
	}
	id := s.newID()
	// RFC3339Nano (not RFC3339) — we need sub-second precision so that
	// lock_until / available_at in Claim's comparison (`locked_until <
	// now`) works correctly when a dispatcher sleeps for tens of
	// milliseconds during a crash-recovery test. RFC3339 truncates
	// fractional seconds, so two events snapped to the same wall-clock
	// second compare string-equal even though they're 50ms apart.
	now := s.now().UTC().Format(time.RFC3339Nano)

	ex := txn
	if ex == nil {
		ex = s.DB
	}
	// available_at must use the SAME fmt as the comparable nowStr in Claim
	// (`available_at <= ?`); mixing RFC3339 (no fractional) with RFC3339Nano
	// in a lexicographic comparison breaks sub-second ordering.
	q := `INSERT INTO outbox_events
		(event_id, aggregate_type, aggregate_id, event_type,
		 payload_json, status, available_at, created_at)
		VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?)`
	if _, err := exec(ctx, ex, q,
		id, p.AggregateType, p.AggregateID, p.EventType,
		string(p.Payload), avail.UTC().Format(time.RFC3339Nano), now,
	); err != nil {
		return "", fmt.Errorf("outbox insert: %w", err)
	}
	return id, nil
}

// InsertAudit records a lifecycle fact that is retained for audit/retention
// queries but has no dispatcher side effect. Audit event types are closed and
// must be classified in event_types.go; the row is born PROCESSED atomically.
func (s *Store) InsertAudit(ctx context.Context, txn Executor, p InsertParams) (string, error) {
	id := s.newID()
	if err := InsertAuditTx(ctx, txn, id, p); err != nil {
		return "", err
	}
	return id, nil
}

// InsertAuditTx writes a known audit-only event inside the caller's
// transaction. available_at, created_at, and processed_at are the same
// durable occurrence timestamp, so an audit fact is never claimable.
func InsertAuditTx(ctx context.Context, txn Executor, eventID string, p InsertParams) error {
	if txn == nil {
		return fmt.Errorf("outbox: audit insert requires the producer transaction")
	}
	if eventID == "" || p.EventType == "" || p.AggregateType == "" || p.AggregateID == "" {
		return ErrInvalidEvent
	}
	if !isAuditOnlyEventType(EventType(p.EventType)) {
		return fmt.Errorf("outbox: event type %q is not classified audit-only", p.EventType)
	}
	if len(p.Payload) == 0 {
		p.Payload = []byte("{}")
	}
	if !json.Valid(p.Payload) {
		return fmt.Errorf("outbox: payload is not valid JSON")
	}
	at := p.AvailableAt
	if at.IsZero() {
		at = time.Now().UTC()
	}
	atText := at.UTC().Format(time.RFC3339Nano)
	_, err := txn.ExecContext(ctx, `INSERT OR IGNORE INTO outbox_events
		(event_id, aggregate_type, aggregate_id, event_type, payload_json,
		 status, available_at, processed_at, created_at)
		VALUES (?, ?, ?, ?, ?, 'PROCESSED', ?, ?, ?)`,
		eventID, p.AggregateType, p.AggregateID, p.EventType, string(p.Payload), atText, atText, atText)
	if err != nil {
		return fmt.Errorf("outbox audit insert: %w", err)
	}
	return nil
}

// Enqueue is a thin wrapper around Insert so callers can hand a
// fully-built InsertParams to the store without duplicating validation.
// Returns the generated event_id when the row commits cleanly.
func (s *Store) Enqueue(ctx context.Context, txn Executor, p InsertParams) (string, error) {
	return s.Insert(ctx, txn, p)
}

// Executor is the interface satisfied by both *sql.DB and *sql.Tx.
//
// We accept this in Insert so producers can pass either a top-level
// connection (auto-commit) or a *sql.Tx (transactional with their own
// state changes).
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func exec(ctx context.Context, ex Executor, q string, args ...any) (sql.Result, error) {
	return ex.ExecContext(ctx, q, args...)
}

// Claim atomically transitions a batch of PENDING (or expired-PROCESSING)
// rows to PROCESSING, stamping locked_by/locked_until/attempt_count and a
// fresh fencing token. Every returned Event carries the token required for
// all subsequent compare-and-swap writes.
//
// Per the PR 8 spec:
//
//	UPDATE outbox_events
//	SET status='PROCESSING', locked_by=?, locked_until=?, attempt_count=attempt_count+1
//	WHERE event_id IN (
//	    SELECT event_id FROM outbox_events
//	    WHERE status IN ('PENDING','PROCESSING')
//	      AND available_at <= ?
//	      AND (status='PENDING' OR locked_until < ?)
//	    ORDER BY created_at LIMIT ?)
//	RETURNING event_id, event_type, aggregate_type, aggregate_id, payload_json, attempt_count, created_at
//
// SQLite supports RETURNING from 3.35; earlier versions return an error
// here (fail-fast at startup rather than silently dropping events).
func (s *Store) Claim(ctx context.Context, lockedBy string, lockUntil time.Time, batchSize int) ([]Event, error) {
	if batchSize <= 0 {
		batchSize = 32
	}
	query := `
UPDATE outbox_events
SET status = 'PROCESSING',
    locked_by = ?,
    locked_until = ?,
    fence_token = ?,
    attempt_count = attempt_count + 1
WHERE event_id IN (
    SELECT event_id FROM outbox_events
    WHERE event_id IS NOT NULL
      AND status IN ('PENDING','PROCESSING')
      AND available_at <= ?
      AND (
          status = 'PENDING'
          OR locked_until IS NULL
          OR locked_until < ?
      )
    ORDER BY created_at ASC
    LIMIT ?
)
RETURNING event_id, event_type, aggregate_type, aggregate_id,
          payload_json, attempt_count, fence_token, created_at`

	nowStr := s.now().UTC().Format(time.RFC3339Nano)
	fenceToken := s.newFenceToken()
	rows, err := s.DB.QueryContext(ctx, query,
		lockedBy, lockUntil.UTC().Format(time.RFC3339Nano), fenceToken,
		nowStr, nowStr,
		batchSize,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox claim: %w", err)
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var (
			eventID, evtType, aggType, aggID, payload, claimedFenceToken string
			attempt                                                      int
			createdAt                                                    string
		)
		if err := rows.Scan(&eventID, &evtType, &aggType, &aggID, &payload, &attempt, &claimedFenceToken, &createdAt); err != nil {
			return nil, fmt.Errorf("outbox claim scan: %w", err)
		}
		e := Event{
			EventID:       eventID,
			EventType:     evtType,
			AggregateType: aggType,
			AggregateID:   aggID,
			Payload:       []byte(payload),
			AttemptCount:  attempt,
			FenceToken:    claimedFenceToken,
		}
		if t, err := time.Parse(time.RFC3339, createdAt); err == nil {
			e.CreatedAt = t
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox claim rows: %w", err)
	}
	return out, nil
}

// MarkProcessed sets status=PROCESSED and processed_at=now only while the
// supplied fencing token still owns the PROCESSING row.
func (s *Store) MarkProcessed(ctx context.Context, eventID, fenceToken string) error {
	if eventID == "" || fenceToken == "" {
		return ErrInvalidEvent
	}
	now := s.now().UTC().Format(time.RFC3339Nano)
	result, err := s.DB.ExecContext(ctx,
		`UPDATE outbox_events
		 SET status = 'PROCESSED', processed_at = ?, locked_by = NULL,
		     locked_until = NULL, last_error = NULL
		 WHERE event_id = ? AND status = 'PROCESSING' AND fence_token = ?
		   AND locked_until > ?`,
		now, eventID, fenceToken, now,
	)
	if err != nil {
		return fmt.Errorf("outbox mark processed: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("outbox mark processed rows: %w", err)
	} else if n != 1 {
		return fmt.Errorf("outbox mark processed %q: %w", eventID, ErrLeaseLost)
	}
	return nil
}

// MarkFailed sets status=FAILED with the recorded error only while the
// supplied fencing token still owns the PROCESSING row.
func (s *Store) MarkFailed(ctx context.Context, eventID, fenceToken, lastErr string) error {
	if eventID == "" || fenceToken == "" {
		return ErrInvalidEvent
	}
	now := s.now().UTC().Format(time.RFC3339Nano)
	result, err := s.DB.ExecContext(ctx,
		`UPDATE outbox_events
		 SET status = 'FAILED', processed_at = ?, last_error = ?,
		     locked_by = NULL, locked_until = NULL
		 WHERE event_id = ? AND status = 'PROCESSING' AND fence_token = ?
		   AND locked_until > ?`,
		now, lastErr, eventID, fenceToken, now,
	)
	if err != nil {
		return fmt.Errorf("outbox mark failed: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("outbox mark failed rows: %w", err)
	} else if n != 1 {
		return fmt.Errorf("outbox mark failed %q: %w", eventID, ErrLeaseLost)
	}
	return nil
}

// ExtendLock re-stamps locked_until and keeps status=PROCESSING only while
// the supplied fencing token still owns the row. The dispatcher deliberately
// clears locked_by to release the row for the next claim after lock expiry;
// fence_token remains the CAS identity until the next Claim replaces it.
func (s *Store) ExtendLock(ctx context.Context, eventID, fenceToken string, lockUntil time.Time, lastErr string) error {
	if eventID == "" || fenceToken == "" {
		return ErrInvalidEvent
	}
	now := s.now().UTC().Format(time.RFC3339Nano)
	result, err := s.DB.ExecContext(ctx,
		`UPDATE outbox_events
		 SET locked_until = ?, last_error = ?, locked_by = NULL
		 WHERE event_id = ? AND status = 'PROCESSING' AND fence_token = ?
		   AND locked_until > ?`,
		lockUntil.UTC().Format(time.RFC3339Nano), lastErr, eventID, fenceToken, now,
	)
	if err != nil {
		return fmt.Errorf("outbox extend lock: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("outbox extend lock rows: %w", err)
	} else if n != 1 {
		return fmt.Errorf("outbox extend lock %q: %w", eventID, ErrLeaseLost)
	}
	return nil
}

// CountByStatus is a tiny diagnostic helper.
func (s *Store) CountByStatus(ctx context.Context, status Status) (int64, error) {
	var n int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE status = ?`,
		string(status),
	).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// PendingCount returns the count of outbox events currently in
// PENDING state. Used by the metrics supervisor (spec §14 follow-up)
// to refresh velox_master_outbox_pending without scanning the upper
// StatusProcessed/PENDING/PROCESSING/FAILED partition.
//
// Cheap because the outbox_events table has an index on (status,
// created_at) per migration 026; the supervisor polls this every
// 15s and the cardinality is bounded by the actual queue depth
// (not the total events emitted over the master lifetime).
func (s *Store) PendingCount(ctx context.Context) (int64, error) {
	var n int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'`,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("outbox pending count: %w", err)
	}
	return n, nil
}

// GetByID retrieves an event by primary key; useful for tests/exploration.
func (s *Store) GetByID(ctx context.Context, eventID string) (*Event, string, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT event_id, event_type, aggregate_type, aggregate_id,
		        payload_json, status, attempt_count, last_error, fence_token, created_at
		 FROM outbox_events WHERE event_id = ?`, eventID)
	var (
		eid, et, at, ai, pl, status, fenceToken, createdAt string
		attempt                                            int
		lastErr                                            sql.NullString
	)
	if err := row.Scan(&eid, &et, &at, &ai, &pl, &status, &attempt, &lastErr, &fenceToken, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", nil
		}
		return nil, "", err
	}
	if t, err := time.Parse(time.RFC3339, createdAt); err == nil {
		return &Event{
			EventID:       eid,
			EventType:     et,
			AggregateType: at,
			AggregateID:   ai,
			Payload:       []byte(pl),
			AttemptCount:  attempt,
			FenceToken:    fenceToken,
			CreatedAt:     t,
		}, status, nil
	}
	return &Event{
		EventID:       eid,
		EventType:     et,
		AggregateType: at,
		AggregateID:   ai,
		Payload:       []byte(pl),
		AttemptCount:  attempt,
		FenceToken:    fenceToken,
	}, status, nil
}

// DrainLegacyEventsResult reports the outcome of a DrainLegacyEvents call.
type DrainLegacyEventsResult struct {
	TotalDiscarded int            `json:"total_discarded"`
	ByEventType    map[string]int `json:"by_event_type"`
}

// DrainLegacyEvents atomically marks all PENDING or PROCESSING outbox
// events whose event_type matches any entry in legacyTypes as
// DISCARDED_LEGACY_CUTOVER. Returns counts per type for audit.
//
// This is the one-time migration for residual legacy outbox events
// (WORKFLOW_STEP_READY, etc.) after the producers were stopped and
// the no-op handlers were removed. Events already PROCESSED or FAILED
// are left untouched.
func (s *Store) DrainLegacyEvents(ctx context.Context, legacyTypes []string) (DrainLegacyEventsResult, error) {
	var res DrainLegacyEventsResult
	res.ByEventType = make(map[string]int)

	if len(legacyTypes) == 0 {
		return res, nil
	}

	// Build IN clause placeholders safely.
	placeholders := make([]string, len(legacyTypes))
	args := make([]interface{}, len(legacyTypes))
	for i, t := range legacyTypes {
		placeholders[i] = "?"
		args[i] = t
	}
	inClause := "(" + strings.Join(placeholders, ",") + ")"

	now := s.now().UTC().Format(time.RFC3339Nano)

	// Query counts per type before updating (for audit).
	countQuery := fmt.Sprintf(
		`SELECT event_type, COUNT(*) FROM outbox_events
		 WHERE event_type IN %s AND status IN ('PENDING', 'PROCESSING')
		 GROUP BY event_type`, inClause)
	rows, err := s.DB.QueryContext(ctx, countQuery, args...)
	if err != nil {
		return res, fmt.Errorf("outbox drain count: %w", err)
	}
	for rows.Next() {
		var et string
		var n int
		if err := rows.Scan(&et, &n); err != nil {
			rows.Close()
			return res, fmt.Errorf("outbox drain count scan: %w", err)
		}
		res.ByEventType[et] = n
		res.TotalDiscarded += n
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return res, fmt.Errorf("outbox drain count rows: %w", err)
	}
	rows.Close()

	if res.TotalDiscarded == 0 {
		return res, nil
	}

	// Atomically mark as DISCARDED_LEGACY_CUTOVER.
	updateQuery := fmt.Sprintf(
		`UPDATE outbox_events
		 SET status = 'DISCARDED_LEGACY_CUTOVER',
		     processed_at = ?,
		     locked_by = NULL,
		     locked_until = NULL
		 WHERE event_type IN %s AND status IN ('PENDING', 'PROCESSING')`, inClause)
	updateArgs := append([]interface{}{now}, args...)
	if _, err := s.DB.ExecContext(ctx, updateQuery, updateArgs...); err != nil {
		return res, fmt.Errorf("outbox drain update: %w", err)
	}

	return res, nil
}
