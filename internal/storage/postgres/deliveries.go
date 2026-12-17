package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/apple/webhook-delivery-service/internal/crypto"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/jackc/pgx/v5"
)

func (s *Store) IngestEvent(
	ctx context.Context,
	customerID string,
	eventType string,
	payload json.RawMessage,
	idempotencyKey *string,
) (domain.Event, []domain.Delivery, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("begin ingest tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if idempotencyKey != nil && *idempotencyKey == "" {
		idempotencyKey = nil
	}

	ev := domain.Event{
		ID:             crypto.NewID("evt"),
		CustomerID:     customerID,
		EventType:      eventType,
		Payload:        payload,
		IdempotencyKey: idempotencyKey,
	}

	if idempotencyKey != nil {
		err = tx.QueryRow(ctx, `
			INSERT INTO events (id, customer_id, event_type, payload, idempotency_key)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (customer_id, idempotency_key) WHERE idempotency_key IS NOT NULL
			DO NOTHING
			RETURNING created_at
		`, ev.ID, ev.CustomerID, ev.EventType, ev.Payload, ev.IdempotencyKey).Scan(&ev.CreatedAt)

		if errors.Is(err, pgx.ErrNoRows) {
			// Duplicate idempotency key: load existing event and deliveries
			var existing domain.Event
			err = tx.QueryRow(ctx, `
				SELECT id, customer_id, event_type, payload, idempotency_key, created_at
				FROM events
				WHERE customer_id = $1 AND idempotency_key = $2
			`, customerID, *idempotencyKey).Scan(
				&existing.ID, &existing.CustomerID, &existing.EventType,
				&existing.Payload, &existing.IdempotencyKey, &existing.CreatedAt,
			)
			if err != nil {
				return domain.Event{}, nil, false, fmt.Errorf("load deduplicated event: %w", err)
			}

			deliveries, err := listDeliveriesTx(ctx, tx, existing.ID)
			if err != nil {
				return domain.Event{}, nil, false, err
			}
			if err := tx.Commit(ctx); err != nil {
				return domain.Event{}, nil, false, err
			}
			return existing, deliveries, true, nil
		}
		if err != nil {
			return domain.Event{}, nil, false, fmt.Errorf("insert idempotent event: %w", err)
		}
	} else {
		err = tx.QueryRow(ctx, `
			INSERT INTO events (id, customer_id, event_type, payload, idempotency_key)
			VALUES ($1, $2, $3, $4, NULL)
			RETURNING created_at
		`, ev.ID, ev.CustomerID, ev.EventType, ev.Payload).Scan(&ev.CreatedAt)
		if err != nil {
			return domain.Event{}, nil, false, fmt.Errorf("insert event: %w", err)
		}
	}

	// Find all active matching endpoints in deterministic order to avoid lock ordering deadlocks.
	rows, err := tx.Query(ctx, `
		SELECT id, max_retries
		FROM endpoints
		WHERE customer_id = $1
		  AND is_active = TRUE
		  AND (cardinality(event_types) = 0 OR $2 = ANY(event_types))
		ORDER BY id ASC
	`, customerID, eventType)
	if err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("query matching endpoints: %w", err)
	}

	type epTarget struct {
		id         string
		maxRetries int
	}
	var targets []epTarget
	for rows.Next() {
		var t epTarget
		if err := rows.Scan(&t.id, &t.maxRetries); err != nil {
			rows.Close()
			return domain.Event{}, nil, false, fmt.Errorf("scan endpoint target: %w", err)
		}
		targets = append(targets, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("iterate endpoint targets: %w", err)
	}

	deliveries := make([]domain.Delivery, 0, len(targets))
	for _, t := range targets {
		var seq int64
		err := tx.QueryRow(ctx, `
			UPDATE endpoints
			SET next_seq = next_seq + 1, updated_at = NOW()
			WHERE id = $1
			RETURNING next_seq
		`, t.id).Scan(&seq)
		if err != nil {
			return domain.Event{}, nil, false, fmt.Errorf("increment endpoint sequence: %w", err)
		}

		d := domain.Delivery{
			ID:          crypto.NewID("del"),
			EventID:     ev.ID,
			CustomerID:  customerID,
			EndpointID:  t.id,
			SequenceNum: seq,
			Status:      domain.StatusPending,
			MaxRetries:  t.maxRetries,
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO deliveries (id, event_id, customer_id, endpoint_id, sequence_num, status, max_retries, next_attempt_at)
			VALUES ($1, $2, $3, $4, $5, 'pending', $6, NOW())
			RETURNING next_attempt_at, created_at, updated_at
		`, d.ID, d.EventID, d.CustomerID, d.EndpointID, d.SequenceNum, d.MaxRetries).Scan(
			&d.NextAttemptAt, &d.CreatedAt, &d.UpdatedAt,
		)
		if err != nil {
			return domain.Event{}, nil, false, fmt.Errorf("insert delivery: %w", err)
		}
		deliveries = append(deliveries, d)
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("commit ingest tx: %w", err)
	}

	return ev, deliveries, false, nil
}

func listDeliveriesTx(ctx context.Context, tx pgx.Tx, eventID string) ([]domain.Delivery, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, event_id, customer_id, endpoint_id, sequence_num, status, attempt_count,
		       max_retries, next_attempt_at, locked_by, lease_expires_at, last_error,
		       last_status_code, completed_at, created_at, updated_at
		FROM deliveries
		WHERE event_id = $1
		ORDER BY sequence_num ASC
	`, eventID)
	if err != nil {
		return nil, fmt.Errorf("list deliveries by event: %w", err)
	}
	defer rows.Close()

	var out []domain.Delivery
	for rows.Next() {
		var d domain.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
			&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.LockedBy, &d.LeaseExpiresAt,
			&d.LastError, &d.LastStatusCode, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

type ClaimResult struct {
	Delivery  *domain.Delivery
	WaitUntil *time.Time
	Reclaimed bool
}

// ClaimHeadOfLineDelivery atomically claims the lowest sequence_num delivery for an endpoint.
// If the head-of-line delivery is waiting for retry backoff, WaitUntil is returned and later
// deliveries are NOT skipped, preserving strict per-endpoint ordering.
func (s *Store) ClaimHeadOfLineDelivery(
	ctx context.Context,
	endpointID string,
	workerID string,
	leaseDuration time.Duration,
) (ClaimResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("begin claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var d domain.Delivery
	var now time.Time
	err = tx.QueryRow(ctx, `
		SELECT d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		       d.attempt_count, d.max_retries, d.next_attempt_at, d.locked_by, d.lease_expires_at,
		       d.fence_token, d.last_error, d.last_status_code, d.created_at, d.updated_at,
		       e.event_type, e.payload, ep.url, ep.secret, ep.timeout_ms, NOW()
		FROM deliveries d
		JOIN events e ON e.id = d.event_id
		JOIN endpoints ep ON ep.id = d.endpoint_id
		WHERE d.endpoint_id = $1
		  AND d.status IN ('pending', 'in_flight', 'retrying')
		ORDER BY d.sequence_num ASC
		LIMIT 1
		FOR UPDATE OF d
	`, endpointID).Scan(
		&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
		&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.LockedBy, &d.LeaseExpiresAt,
		&d.FenceToken, &d.LastError, &d.LastStatusCode, &d.CreatedAt, &d.UpdatedAt,
		&d.EventType, &d.Payload, &d.URL, &d.Secret, &d.TimeoutMS, &now,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Commit(ctx)
		return ClaimResult{}, nil
	}
	if err != nil {
		return ClaimResult{}, fmt.Errorf("query head-of-line delivery: %w", err)
	}

	var reclaimed bool
	if d.Status == domain.StatusInFlight {
		if d.LeaseExpiresAt != nil && d.LeaseExpiresAt.After(now) {
			// Another active worker owns this delivery.
			_ = tx.Commit(ctx)
			return ClaimResult{WaitUntil: d.LeaseExpiresAt}, nil
		}

		// Lease expired: previous worker crashed during delivery.
		reclaimed = true
		prevWorker := "unknown"
		if d.LockedBy != nil {
			prevWorker = *d.LockedBy
		}
		attemptNum := d.AttemptCount + 1
		_, err = tx.Exec(ctx, `
			INSERT INTO delivery_attempts (
				id, delivery_id, event_id, customer_id, endpoint_id, attempt_number,
				worker_id, error_message, duration_ms, outcome, started_at, finished_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 'worker_interrupted', $9, $9)
		`, crypto.NewID("att"), d.ID, d.EventID, d.CustomerID, d.EndpointID, attemptNum,
			prevWorker, fmt.Sprintf("worker lease expired; reclaimed by %s", workerID), now)
		if err != nil {
			return ClaimResult{}, fmt.Errorf("record interrupted attempt: %w", err)
		}
		d.AttemptCount = attemptNum
		// Do not penalize customer retry budget for an infrastructure crash.
		d.MaxRetries++
	} else if d.NextAttemptAt.After(now) {
		// Head-of-line is scheduled for future retry; block subsequent sequence_nums.
		_ = tx.Commit(ctx)
		return ClaimResult{WaitUntil: &d.NextAttemptAt}, nil
	}

	leaseExpires := now.Add(leaseDuration)
	newFence := d.FenceToken + 1
	_, err = tx.Exec(ctx, `
		UPDATE deliveries
		SET status = 'in_flight',
		    locked_by = $1,
		    lease_expires_at = $2,
		    fence_token = $3,
		    attempt_count = $4,
		    max_retries = $5,
		    updated_at = NOW()
		WHERE id = $6
	`, workerID, leaseExpires, newFence, d.AttemptCount, d.MaxRetries, d.ID)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("claim delivery: %w", err)
	}

	d.Status = domain.StatusInFlight
	d.LockedBy = &workerID
	d.LeaseExpiresAt = &leaseExpires
	d.FenceToken = newFence

	if err := tx.Commit(ctx); err != nil {
		return ClaimResult{}, fmt.Errorf("commit claim tx: %w", err)
	}
	return ClaimResult{Delivery: &d, Reclaimed: reclaimed}, nil
}

func (s *Store) ExtendLease(ctx context.Context, deliveryID, workerID string, fenceToken int64, leaseDuration time.Duration) (bool, error) {
	cmd, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET lease_expires_at = NOW() + $1::interval, updated_at = NOW()
		WHERE id = $2 AND locked_by = $3 AND fence_token = $4 AND status = 'in_flight'
	`, fmt.Sprintf("%d milliseconds", leaseDuration.Milliseconds()), deliveryID, workerID, fenceToken)
	if err != nil {
		return false, err
	}
	return cmd.RowsAffected() > 0, nil
}

func (s *Store) CompleteDeliverySuccess(
	ctx context.Context,
	deliveryID string,
	workerID string,
	fenceToken int64,
	attempt domain.DeliveryAttempt,
) (hasMoreReady bool, nextWait *time.Time, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("begin success tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	cmd, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = 'succeeded',
		    attempt_count = $1,
		    last_status_code = $2,
		    last_error = '',
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $3 AND locked_by = $4 AND fence_token = $5 AND status = 'in_flight'
	`, attempt.AttemptNumber, attempt.HTTPStatus, deliveryID, workerID, fenceToken)
	if err != nil {
		return false, nil, fmt.Errorf("mark delivery succeeded: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return false, nil, fmt.Errorf("%w: delivery %s (worker=%s, fence=%d)", ErrFenceLost, deliveryID, workerID, fenceToken)
	}

	if err := insertAttemptTx(ctx, tx, attempt); err != nil {
		return false, nil, err
	}

	hasMoreReady, nextWait, err = peekNextEndpointDeliveryTx(ctx, tx, attempt.EndpointID)
	if err != nil {
		return false, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, nil, fmt.Errorf("commit success tx: %w", err)
	}
	return hasMoreReady, nextWait, nil
}

func (s *Store) CompleteDeliveryFailure(
	ctx context.Context,
	deliveryID string,
	workerID string,
	fenceToken int64,
	attempt domain.DeliveryAttempt,
	nextStatus domain.DeliveryStatus,
	nextAttemptAt time.Time,
) (hasMoreReady bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin failure tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var completedAt *time.Time
	if nextStatus == domain.StatusDLQ {
		now := time.Now()
		completedAt = &now
	}

	cmd, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = $1,
		    attempt_count = $2,
		    last_status_code = $3,
		    last_error = $4,
		    next_attempt_at = $5,
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    completed_at = $6,
		    updated_at = NOW()
		WHERE id = $7 AND locked_by = $8 AND fence_token = $9 AND status = 'in_flight'
	`, string(nextStatus), attempt.AttemptNumber, attempt.HTTPStatus, attempt.ErrorMessage,
		nextAttemptAt, completedAt, deliveryID, workerID, fenceToken)
	if err != nil {
		return false, fmt.Errorf("mark delivery failed: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return false, fmt.Errorf("%w: delivery %s (worker=%s, fence=%d)", ErrFenceLost, deliveryID, workerID, fenceToken)
	}

	if err := insertAttemptTx(ctx, tx, attempt); err != nil {
		return false, err
	}

	if nextStatus == domain.StatusDLQ {
		hasMoreReady, _, err = peekNextEndpointDeliveryTx(ctx, tx, attempt.EndpointID)
		if err != nil {
			return false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit failure tx: %w", err)
	}
	return hasMoreReady, nil
}

func (s *Store) ReleaseInterruptedDelivery(ctx context.Context, deliveryID, workerID string, fenceToken int64, reason string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'pending',
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    last_error = $1,
		    next_attempt_at = NOW(),
		    updated_at = NOW()
		WHERE id = $2 AND locked_by = $3 AND fence_token = $4 AND status = 'in_flight'
	`, reason, deliveryID, workerID, fenceToken)
	return err
}

func insertAttemptTx(ctx context.Context, tx pgx.Tx, a domain.DeliveryAttempt) error {
	if a.ID == "" {
		a.ID = crypto.NewID("att")
	}
	headersJSON, _ := json.Marshal(a.RequestHeaders)
	if len(headersJSON) == 0 {
		headersJSON = []byte("{}")
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (
			id, delivery_id, event_id, customer_id, endpoint_id, attempt_number,
			worker_id, http_status, request_headers, response_body, error_message,
			duration_ms, outcome, started_at, finished_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
	`, a.ID, a.DeliveryID, a.EventID, a.CustomerID, a.EndpointID, a.AttemptNumber,
		a.WorkerID, a.HTTPStatus, headersJSON, a.ResponseBody, a.ErrorMessage,
		a.DurationMS, string(a.Outcome), a.StartedAt, a.FinishedAt)
	if err != nil {
		return fmt.Errorf("insert delivery attempt: %w", err)
	}
	return nil
}

func peekNextEndpointDeliveryTx(ctx context.Context, tx pgx.Tx, endpointID string) (bool, *time.Time, error) {
	var status string
	var nextAttempt time.Time
	var now time.Time
	err := tx.QueryRow(ctx, `
		SELECT status, next_attempt_at, NOW()
		FROM deliveries
		WHERE endpoint_id = $1
		  AND status IN ('pending', 'in_flight', 'retrying')
		ORDER BY sequence_num ASC
		LIMIT 1
	`, endpointID).Scan(&status, &nextAttempt, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	if status == string(domain.StatusInFlight) {
		return false, nil, nil
	}
	if nextAttempt.After(now) {
		return false, &nextAttempt, nil
	}
	return true, nil, nil
}

// RecoverExpiredLeases finds deliveries stuck in 'in_flight' whose worker lease has expired,
// records an interruption audit row, and returns their endpoint IDs for immediate re-dispatch.
func (s *Store) RecoverExpiredLeases(ctx context.Context, limit int) ([]string, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin recover leases tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, event_id, customer_id, endpoint_id, attempt_count, locked_by, NOW()
		FROM deliveries
		WHERE status = 'in_flight' AND lease_expires_at < NOW()
		ORDER BY lease_expires_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("query expired leases: %w", err)
	}

	type staleRow struct {
		id, eventID, customerID, endpointID string
		attemptCount                        int
		lockedBy                            *string
		now                                 time.Time
	}
	var stale []staleRow
	for rows.Next() {
		var r staleRow
		if err := rows.Scan(&r.id, &r.eventID, &r.customerID, &r.endpointID, &r.attemptCount, &r.lockedBy, &r.now); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan expired lease: %w", err)
		}
		stale = append(stale, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(stale) == 0 {
		_ = tx.Commit(ctx)
		return nil, nil
	}

	endpointSet := make(map[string]struct{})
	for _, r := range stale {
		prevWorker := "unknown"
		if r.lockedBy != nil {
			prevWorker = *r.lockedBy
		}
		newAttempt := r.attemptCount + 1
		_, err := tx.Exec(ctx, `
			INSERT INTO delivery_attempts (
				id, delivery_id, event_id, customer_id, endpoint_id, attempt_number,
				worker_id, error_message, duration_ms, outcome, started_at, finished_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 'worker_interrupted', $9, $9)
		`, crypto.NewID("att"), r.id, r.eventID, r.customerID, r.endpointID, newAttempt,
			prevWorker, "worker lease expired; recovered by lease sweeper", r.now)
		if err != nil {
			return nil, fmt.Errorf("insert lease recovery attempt: %w", err)
		}

		_, err = tx.Exec(ctx, `
			UPDATE deliveries
			SET status = 'pending',
			    attempt_count = $1,
			    max_retries = max_retries + 1,
			    locked_by = NULL,
			    lease_expires_at = NULL,
			    last_error = 'worker crash recovered',
			    next_attempt_at = NOW(),
			    updated_at = NOW()
			WHERE id = $2
		`, newAttempt, r.id)
		if err != nil {
			return nil, fmt.Errorf("reset expired delivery: %w", err)
		}
		endpointSet[r.endpointID] = struct{}{}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit recover leases tx: %w", err)
	}

	endpoints := make([]string, 0, len(endpointSet))
	for ep := range endpointSet {
		endpoints = append(endpoints, ep)
	}
	return endpoints, nil
}

// FindDueEndpoints returns distinct endpoint IDs whose head-of-line delivery is due for execution.
func (s *Store) FindDueEndpoints(ctx context.Context, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		WITH hol AS (
			SELECT DISTINCT ON (endpoint_id) endpoint_id, status, next_attempt_at
			FROM deliveries
			WHERE status IN ('pending', 'in_flight', 'retrying')
			ORDER BY endpoint_id, sequence_num ASC
		)
		SELECT endpoint_id
		FROM hol
		WHERE status IN ('pending', 'retrying') AND next_attempt_at <= NOW()
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("find due endpoints: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) ReplayDelivery(ctx context.Context, customerID, deliveryID string) (*domain.Delivery, error) {
	query := `
		UPDATE deliveries d
		SET status = 'pending',
		    max_retries = d.attempt_count + ep.max_retries,
		    next_attempt_at = NOW(),
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    completed_at = NULL,
		    last_error = '',
		    updated_at = NOW()
		FROM endpoints ep
		WHERE ep.id = d.endpoint_id
		  AND d.id = $1
		  AND d.status != 'in_flight'
	`
	args := []any{deliveryID}
	if customerID != "" {
		query += ` AND d.customer_id = $2`
		args = append(args, customerID)
	}
	query += `
		RETURNING d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		          d.attempt_count, d.max_retries, d.next_attempt_at, d.created_at, d.updated_at
	`
	var d domain.Delivery
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
		&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.CreatedAt, &d.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("replay delivery: %w", err)
	}
	return &d, nil
}

func (s *Store) ReplayEvent(ctx context.Context, customerID, eventID string) ([]domain.Delivery, error) {
	query := `
		UPDATE deliveries d
		SET status = 'pending',
		    max_retries = d.attempt_count + ep.max_retries,
		    next_attempt_at = NOW(),
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    completed_at = NULL,
		    last_error = '',
		    updated_at = NOW()
		FROM endpoints ep
		WHERE ep.id = d.endpoint_id
		  AND d.event_id = $1
		  AND d.status != 'in_flight'
	`
	args := []any{eventID}
	if customerID != "" {
		query += ` AND d.customer_id = $2`
		args = append(args, customerID)
	}
	query += `
		RETURNING d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		          d.attempt_count, d.max_retries, d.next_attempt_at, d.created_at, d.updated_at
	`
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("replay event: %w", err)
	}
	defer rows.Close()

	var out []domain.Delivery
	for rows.Next() {
		var d domain.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
			&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.CreatedAt, &d.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

func (s *Store) ReplayDLQ(ctx context.Context, customerID string, limit int) ([]domain.Delivery, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `
		WITH target AS (
			SELECT d.id
			FROM deliveries d
			WHERE d.status = 'dlq'
	`
	args := []any{}
	if customerID != "" {
		query += ` AND d.customer_id = $1`
		args = append(args, customerID)
		query += fmt.Sprintf(` ORDER BY d.created_at ASC LIMIT $2`)
		args = append(args, limit)
	} else {
		query += ` ORDER BY d.created_at ASC LIMIT $1`
		args = append(args, limit)
	}
	query += `
		)
		UPDATE deliveries d
		SET status = 'pending',
		    max_retries = d.attempt_count + ep.max_retries,
		    next_attempt_at = NOW(),
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    completed_at = NULL,
		    last_error = '',
		    updated_at = NOW()
		FROM endpoints ep, target t
		WHERE d.id = t.id AND ep.id = d.endpoint_id
		RETURNING d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		          d.attempt_count, d.max_retries, d.next_attempt_at, d.created_at, d.updated_at
	`
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("replay dlq: %w", err)
	}
	defer rows.Close()

	var out []domain.Delivery
	for rows.Next() {
		var d domain.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
			&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.CreatedAt, &d.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) ListEvents(ctx context.Context, customerID string, limit, offset int) ([]domain.Event, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	query := `
		SELECT id, customer_id, event_type, payload, idempotency_key, created_at
		FROM events
	`
	var args []any
	if customerID != "" {
		query += ` WHERE customer_id = $1 ORDER BY created_at DESC LIMIT $2 OFFSET $3`
		args = []any{customerID, limit, offset}
	} else {
		query += ` ORDER BY created_at DESC LIMIT $1 OFFSET $2`
		args = []any{limit, offset}
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	var events []domain.Event
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.ID, &ev.CustomerID, &ev.EventType, &ev.Payload, &ev.IdempotencyKey, &ev.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

func (s *Store) GetEventWithDeliveries(ctx context.Context, customerID, eventID string) (*domain.Event, []domain.Delivery, error) {
	query := `SELECT id, customer_id, event_type, payload, idempotency_key, created_at FROM events WHERE id = $1`
	args := []any{eventID}
	if customerID != "" {
		query += ` AND customer_id = $2`
		args = append(args, customerID)
	}
	var ev domain.Event
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&ev.ID, &ev.CustomerID, &ev.EventType, &ev.Payload, &ev.IdempotencyKey, &ev.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		       d.attempt_count, d.max_retries, d.next_attempt_at, d.locked_by, d.lease_expires_at,
		       d.last_error, d.last_status_code, d.completed_at, d.created_at, d.updated_at,
		       ep.url
		FROM deliveries d
		JOIN endpoints ep ON ep.id = d.endpoint_id
		WHERE d.event_id = $1
		ORDER BY d.created_at ASC
	`, eventID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var deliveries []domain.Delivery
	for rows.Next() {
		var d domain.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
			&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.LockedBy, &d.LeaseExpiresAt,
			&d.LastError, &d.LastStatusCode, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt, &d.URL,
		); err != nil {
			return nil, nil, err
		}
		deliveries = append(deliveries, d)
	}
	return &ev, deliveries, rows.Err()
}

func (s *Store) ListDeliveries(ctx context.Context, customerID, status, endpointID string, limit, offset int) ([]domain.Delivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	query := `
		SELECT d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		       d.attempt_count, d.max_retries, d.next_attempt_at, d.locked_by, d.lease_expires_at,
		       d.last_error, d.last_status_code, d.completed_at, d.created_at, d.updated_at,
		       e.event_type, ep.url
		FROM deliveries d
		JOIN events e ON e.id = d.event_id
		JOIN endpoints ep ON ep.id = d.endpoint_id
		WHERE 1=1
	`
	var args []any
	idx := 1
	if customerID != "" {
		query += fmt.Sprintf(` AND d.customer_id = $%d`, idx)
		args = append(args, customerID)
		idx++
	}
	if status != "" {
		query += fmt.Sprintf(` AND d.status = $%d`, idx)
		args = append(args, status)
		idx++
	}
	if endpointID != "" {
		query += fmt.Sprintf(` AND d.endpoint_id = $%d`, idx)
		args = append(args, endpointID)
		idx++
	}
	query += fmt.Sprintf(` ORDER BY d.created_at DESC LIMIT $%d OFFSET $%d`, idx, idx+1)
	args = append(args, limit, offset)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()

	var out []domain.Delivery
	for rows.Next() {
		var d domain.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
			&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.LockedBy, &d.LeaseExpiresAt,
			&d.LastError, &d.LastStatusCode, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt,
			&d.EventType, &d.URL,
		); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) GetDeliveryWithAttempts(ctx context.Context, customerID, deliveryID string) (*domain.Delivery, []domain.DeliveryAttempt, error) {
	query := `
		SELECT d.id, d.event_id, d.customer_id, d.endpoint_id, d.sequence_num, d.status,
		       d.attempt_count, d.max_retries, d.next_attempt_at, d.locked_by, d.lease_expires_at,
		       d.last_error, d.last_status_code, d.completed_at, d.created_at, d.updated_at,
		       e.event_type, e.payload, ep.url
		FROM deliveries d
		JOIN events e ON e.id = d.event_id
		JOIN endpoints ep ON ep.id = d.endpoint_id
		WHERE d.id = $1
	`
	args := []any{deliveryID}
	if customerID != "" {
		query += ` AND d.customer_id = $2`
		args = append(args, customerID)
	}

	var d domain.Delivery
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&d.ID, &d.EventID, &d.CustomerID, &d.EndpointID, &d.SequenceNum, &d.Status,
		&d.AttemptCount, &d.MaxRetries, &d.NextAttemptAt, &d.LockedBy, &d.LeaseExpiresAt,
		&d.LastError, &d.LastStatusCode, &d.CompletedAt, &d.CreatedAt, &d.UpdatedAt,
		&d.EventType, &d.Payload, &d.URL,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, delivery_id, event_id, customer_id, endpoint_id, attempt_number,
		       worker_id, http_status, request_headers, response_body, error_message,
		       duration_ms, outcome, started_at, finished_at
		FROM delivery_attempts
		WHERE delivery_id = $1
		ORDER BY attempt_number ASC, started_at ASC
	`, deliveryID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var attempts []domain.DeliveryAttempt
	for rows.Next() {
		var a domain.DeliveryAttempt
		var hdrBytes []byte
		if err := rows.Scan(
			&a.ID, &a.DeliveryID, &a.EventID, &a.CustomerID, &a.EndpointID, &a.AttemptNumber,
			&a.WorkerID, &a.HTTPStatus, &hdrBytes, &a.ResponseBody, &a.ErrorMessage,
			&a.DurationMS, &a.Outcome, &a.StartedAt, &a.FinishedAt,
		); err != nil {
			return nil, nil, err
		}
		if len(hdrBytes) > 0 {
			_ = json.Unmarshal(hdrBytes, &a.RequestHeaders)
		}
		attempts = append(attempts, a)
	}
	return &d, attempts, rows.Err()
}

func (s *Store) GetDashboardStats(ctx context.Context) (domain.DashboardStats, error) {
	var stats domain.DashboardStats

	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&stats.TotalEvents)
	if err != nil {
		return stats, fmt.Errorf("count events: %w", err)
	}

	err = s.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COUNT(*) FILTER (WHERE status = 'succeeded'),
			COUNT(*) FILTER (WHERE status = 'dlq'),
			COUNT(*) FILTER (WHERE status = 'pending'),
			COUNT(*) FILTER (WHERE status = 'retrying'),
			COUNT(*) FILTER (WHERE status = 'in_flight')
		FROM deliveries
	`).Scan(
		&stats.TotalDeliveries,
		&stats.SucceededDeliveries,
		&stats.FailedDeliveries,
		&stats.PendingDeliveries,
		&stats.RetryingDeliveries,
		&stats.InFlightDeliveries,
	)
	if err != nil {
		return stats, fmt.Errorf("aggregate delivery counts: %w", err)
	}

	err = s.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COUNT(*) FILTER (WHERE attempt_number > 1 AND outcome != 'worker_interrupted'),
			COALESCE(AVG(duration_ms), 0),
			COALESCE(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY duration_ms), 0)
		FROM delivery_attempts
		WHERE outcome != 'worker_interrupted'
	`).Scan(
		&stats.TotalAttempts,
		&stats.TotalRetries,
		&stats.AvgLatencyMS,
		&stats.P50LatencyMS,
		&stats.P95LatencyMS,
		&stats.P99LatencyMS,
	)
	if err != nil {
		return stats, fmt.Errorf("aggregate attempt metrics: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		WITH ev_counts AS (
			SELECT customer_id, COUNT(*) AS cnt FROM events GROUP BY customer_id
		),
		del_counts AS (
			SELECT customer_id,
			       COUNT(*) FILTER (WHERE status = 'succeeded') AS succeeded,
			       COUNT(*) FILTER (WHERE status = 'dlq') AS failed_dlq,
			       COUNT(*) FILTER (WHERE status = 'pending') AS pending,
			       COUNT(*) FILTER (WHERE status = 'retrying') AS retrying
			FROM deliveries
			GROUP BY customer_id
		),
		att_counts AS (
			SELECT customer_id,
			       COUNT(*) FILTER (WHERE attempt_number > 1 AND outcome != 'worker_interrupted') AS retries,
			       COALESCE(AVG(duration_ms) FILTER (WHERE outcome != 'worker_interrupted'), 0) AS avg_ms
			FROM delivery_attempts
			GROUP BY customer_id
		)
		SELECT c.id, c.name,
		       COALESCE(ev.cnt, 0),
		       COALESCE(dc.succeeded, 0),
		       COALESCE(dc.failed_dlq, 0),
		       COALESCE(dc.pending, 0),
		       COALESCE(dc.retrying, 0),
		       COALESCE(ac.retries, 0),
		       COALESCE(ac.avg_ms, 0)
		FROM customers c
		LEFT JOIN ev_counts ev ON ev.customer_id = c.id
		LEFT JOIN del_counts dc ON dc.customer_id = c.id
		LEFT JOIN att_counts ac ON ac.customer_id = c.id
		ORDER BY c.created_at DESC
	`)
	if err != nil {
		return stats, fmt.Errorf("query customer stats: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var cs domain.CustomerStats
		if err := rows.Scan(
			&cs.CustomerID, &cs.CustomerName, &cs.TotalEvents,
			&cs.Succeeded, &cs.FailedDLQ, &cs.Pending, &cs.Retrying,
			&cs.TotalRetries, &cs.AvgLatencyMS,
		); err != nil {
			return stats, err
		}
		stats.CustomerStats = append(stats.CustomerStats, cs)
	}
	return stats, rows.Err()
}

func (s *Store) GetQueueDepthCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT status, COUNT(*)
		FROM deliveries
		GROUP BY status
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := map[string]int64{
		"pending":   0,
		"in_flight": 0,
		"retrying":  0,
		"succeeded": 0,
		"dlq":       0,
	}
	for rows.Next() {
		var status string
		var cnt int64
		if err := rows.Scan(&status, &cnt); err != nil {
			return nil, err
		}
		counts[status] = cnt
	}
	return counts, rows.Err()
}
