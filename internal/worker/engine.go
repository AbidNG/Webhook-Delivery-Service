package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/webhook-delivery-service/internal/config"
	"github.com/apple/webhook-delivery-service/internal/crypto"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/apple/webhook-delivery-service/internal/metrics"
	redisqueue "github.com/apple/webhook-delivery-service/internal/queue/redis"
	"github.com/apple/webhook-delivery-service/internal/storage/postgres"
	"github.com/apple/webhook-delivery-service/pkg/signature"
)

type Engine struct {
	cfg        config.Config
	store      *postgres.Store
	queue      *redisqueue.Queue
	metrics    *metrics.Metrics
	httpClient *http.Client
	logger     *slog.Logger
}

func NewEngine(
	cfg config.Config,
	store *postgres.Store,
	queue *redisqueue.Queue,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Engine {
	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Engine{
		cfg:     cfg,
		store:   store,
		queue:   queue,
		metrics: m,
		httpClient: &http.Client{
			Transport: transport,
			// Do not follow redirects automatically for security/clarity
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		logger: logger.With("worker_id", cfg.WorkerID),
	}
}

// Run starts the worker pool, retry scheduler, crash-recovery sweeper, and metrics refresher.
// It blocks until ctx is cancelled and in-flight jobs finish or ShutdownGracePeriod elapses.
func (e *Engine) Run(ctx context.Context) error {
	e.logger.Info("starting webhook worker engine",
		"concurrency", e.cfg.WorkerConcurrency,
		"stream", e.cfg.StreamName,
		"group", e.cfg.ConsumerGroup,
	)

	jobsCh := make(chan redisqueue.Message, e.cfg.WorkerConcurrency*2)

	// Shutdown context given to active HTTP deliveries once ctx is cancelled.
	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	var bgWG sync.WaitGroup
	var workerWG sync.WaitGroup

	// Start worker pool goroutines.
	for i := 0; i < e.cfg.WorkerConcurrency; i++ {
		workerWG.Add(1)
		go func(slot int) {
			defer workerWG.Done()
			for msg := range jobsCh {
				if ctx.Err() != nil {
					// Shutting down: leave unstarted messages un-acked for XAUTOCLAIM.
					continue
				}
				e.handleMessage(drainCtx, msg)
			}
		}(i)
	}

	// Start background schedulers and crash-recovery sweepers.
	bgWG.Add(3)
	go func() {
		defer bgWG.Done()
		e.runRetryPoller(ctx)
	}()
	go func() {
		defer bgWG.Done()
		e.runRecoverySweeper(ctx)
	}()
	go func() {
		defer bgWG.Done()
		e.runMetricsRefresher(ctx)
	}()

	// Stream reader loop.
	readerErr := e.runStreamReader(ctx, jobsCh)
	close(jobsCh)

	e.logger.Info("worker shutting down; waiting for in-flight deliveries",
		"grace_period", e.cfg.ShutdownGracePeriod,
	)

	done := make(chan struct{})
	go func() {
		workerWG.Wait()
		bgWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		e.logger.Info("worker shutdown completed cleanly")
	case <-time.After(e.cfg.ShutdownGracePeriod):
		e.logger.Warn("shutdown grace period expired; cancelling remaining deliveries")
		drainCancel()
		<-done
	}

	return readerErr
}

func (e *Engine) runStreamReader(ctx context.Context, jobsCh chan<- redisqueue.Message) error {
	batchSize := int64(e.cfg.WorkerConcurrency)
	if batchSize < 1 {
		batchSize = 1
	}
	if batchSize > 32 {
		batchSize = 32
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		msgs, err := e.queue.ReadBatch(ctx, e.cfg.WorkerID, batchSize, 1*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			e.logger.Error("redis stream read error", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		for _, m := range msgs {
			select {
			case jobsCh <- m:
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func (e *Engine) runRetryPoller(ctx context.Context) {
	ticker := time.NewTicker(e.cfg.RetryPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			endpoints, err := e.queue.PopDueRetries(ctx, time.Now(), 100)
			if err != nil {
				if ctx.Err() == nil {
					e.logger.Error("pop due retries failed", "error", err)
				}
				continue
			}
			if len(endpoints) > 0 {
				if err := e.queue.EnqueueEndpoints(ctx, endpoints); err != nil && ctx.Err() == nil {
					e.logger.Error("enqueue due retries failed", "error", err)
				}
			}
		}
	}
}

func (e *Engine) runRecoverySweeper(ctx context.Context) {
	ticker := time.NewTicker(e.cfg.SweeperInterval)
	defer ticker.Stop()

	// Run one sweep immediately on startup so restarts recover pending/stale work fast.
	e.sweepOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.sweepOnce(ctx)
		}
	}
}

func (e *Engine) sweepOnce(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	// 1. Reclaim stale un-acked Redis Stream messages from crashed workers.
	claimed, err := e.queue.AutoClaim(ctx, e.cfg.WorkerID, e.cfg.ClaimIdleDuration, 50)
	if err != nil && ctx.Err() == nil {
		e.logger.Error("redis autoclaim failed", "error", err)
	} else if len(claimed) > 0 {
		epIDs := make([]string, 0, len(claimed))
		for _, m := range claimed {
			epIDs = append(epIDs, m.EndpointID)
			_ = e.queue.AckMessage(ctx, m.ID)
		}
		if err := e.queue.EnqueueEndpoints(ctx, epIDs); err != nil && ctx.Err() == nil {
			e.logger.Error("re-enqueue claimed endpoints failed", "error", err)
		} else {
			e.metrics.CrashRecoveries.WithLabelValues("redis_autoclaim").Add(float64(len(claimed)))
			e.logger.Info("reclaimed stale redis stream messages", "count", len(claimed))
		}
	}

	// 2. Recover Postgres deliveries stuck in_flight after worker crash.
	recoveredEndpoints, err := e.store.RecoverExpiredLeases(ctx, 100)
	if err != nil && ctx.Err() == nil {
		e.logger.Error("recover expired postgres leases failed", "error", err)
	} else if len(recoveredEndpoints) > 0 {
		if err := e.queue.EnqueueEndpoints(ctx, recoveredEndpoints); err != nil && ctx.Err() == nil {
			e.logger.Error("enqueue lease-recovered endpoints failed", "error", err)
		} else {
			e.metrics.CrashRecoveries.WithLabelValues("postgres_lease").Add(float64(len(recoveredEndpoints)))
			e.logger.Info("recovered expired in-flight deliveries", "endpoints", len(recoveredEndpoints))
		}
	}

	// 3. Outbox safety net: ensure any due pending/retrying head-of-line endpoints are queued.
	dueEndpoints, err := e.store.FindDueEndpoints(ctx, 200)
	if err != nil && ctx.Err() == nil {
		e.logger.Error("find due endpoints failed", "error", err)
	} else if len(dueEndpoints) > 0 {
		if err := e.queue.EnqueueEndpoints(ctx, dueEndpoints); err != nil && ctx.Err() == nil {
			e.logger.Error("enqueue due endpoints failed", "error", err)
		}
	}
}

func (e *Engine) runMetricsRefresher(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	refresh := func() {
		counts, err := e.store.GetQueueDepthCounts(ctx)
		if err != nil {
			return
		}
		for status, cnt := range counts {
			e.metrics.QueueDepth.WithLabelValues(status).Set(float64(cnt))
		}
	}

	refresh()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh()
		}
	}
}

func (e *Engine) handleMessage(ctx context.Context, msg redisqueue.Message) {
	// Acquire per-endpoint distributed lock so only one worker executes for this endpoint at a time,
	// preserving strict sequence_num ordering across distributed workers.
	acquired, err := e.queue.AcquireEndpointLock(ctx, msg.EndpointID, e.cfg.WorkerID, e.cfg.LockTTL)
	if err != nil {
		e.logger.Error("acquire endpoint lock error", "endpoint_id", msg.EndpointID, "error", err)
		return
	}
	if !acquired {
		// Another worker is currently delivering for this endpoint; schedule a short wakeup
		// in the retry ZSET so queued events are never stranded by a lock release race.
		_ = e.queue.ScheduleRetry(ctx, msg.EndpointID, time.Now().Add(40*time.Millisecond))
		_ = e.queue.AckMessage(ctx, msg.ID)
		return
	}

	lockReleased := false
	releaseLock := func() {
		if lockReleased {
			return
		}
		lockReleased = true
		relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = e.queue.ReleaseEndpointLock(relCtx, msg.EndpointID, e.cfg.WorkerID)
		cancel()
	}
	defer releaseLock()

	const maxBatchPerLock = 10
	needsReenqueue := false

	for i := 0; i < maxBatchPerLock; i++ {
		if ctx.Err() != nil {
			if i == 0 {
				return
			}
			needsReenqueue = true
			break
		}

		res, hasMore, nextWait, err := e.processHeadOfLine(ctx, msg.EndpointID)
		if err != nil {
			e.logger.Error("process head-of-line failed", "endpoint_id", msg.EndpointID, "error", err)
			return
		}
		if res == "interrupted" {
			return
		}
		if res == "empty" || res == "fence_lost" {
			break
		}
		if res == "wait" || res == "retrying" {
			if nextWait != nil {
				_ = e.queue.ScheduleRetry(ctx, msg.EndpointID, *nextWait)
			}
			break
		}
		if !hasMore {
			if nextWait != nil {
				_ = e.queue.ScheduleRetry(ctx, msg.EndpointID, *nextWait)
			}
			break
		}
		if i == maxBatchPerLock-1 {
			needsReenqueue = true
		}
	}

	// Release the distributed lock BEFORE re-enqueuing so the next worker can acquire immediately.
	releaseLock()
	if needsReenqueue {
		_ = e.queue.EnqueueEndpoint(ctx, msg.EndpointID)
	}
	_ = e.queue.AckMessage(ctx, msg.ID)
}

func (e *Engine) processHeadOfLine(ctx context.Context, endpointID string) (res string, hasMore bool, nextWait *time.Time, err error) {
	claim, err := e.store.ClaimHeadOfLineDelivery(ctx, endpointID, e.cfg.WorkerID, e.cfg.LeaseDuration)
	if err != nil {
		return "", false, nil, err
	}
	if claim.Reclaimed {
		e.metrics.CrashRecoveries.WithLabelValues("postgres_lease").Inc()
		e.logger.Info("reclaimed expired head-of-line delivery",
			"endpoint_id", endpointID,
			"delivery_id", claim.Delivery.ID,
			"sequence_num", claim.Delivery.SequenceNum,
		)
	}
	if claim.Delivery == nil {
		if claim.WaitUntil != nil {
			return "wait", false, claim.WaitUntil, nil
		}
		return "empty", false, nil, nil
	}

	d := claim.Delivery
	e.metrics.InFlightDeliveries.Inc()
	defer e.metrics.InFlightDeliveries.Dec()

	// Heartbeat goroutine renews both Redis lock and Postgres lease while HTTP call is in progress.
	// If either is lost (e.g., after a long GC pause or partition), abort the stale attempt immediately.
	deliveryCtx, deliveryCancel := context.WithCancel(ctx)
	defer deliveryCancel()
	hbCtx, hbCancel := context.WithCancel(ctx)
	var leaseLost atomic.Bool
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		interval := e.cfg.LeaseDuration / 3
		if interval > 500*time.Millisecond {
			interval = 500 * time.Millisecond
		}
		if interval < 50*time.Millisecond {
			interval = 50 * time.Millisecond
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-t.C:
				okLock, lockErr := e.queue.RenewEndpointLock(hbCtx, d.EndpointID, e.cfg.WorkerID, e.cfg.LockTTL)
				okLease, leaseErr := e.store.ExtendLease(hbCtx, d.ID, e.cfg.WorkerID, d.FenceToken, e.cfg.LeaseDuration)
				if (lockErr == nil && !okLock) || (leaseErr == nil && !okLease) {
					leaseLost.Store(true)
					e.logger.Warn("lease or lock lost mid-delivery; aborting stale attempt",
						"delivery_id", d.ID,
						"endpoint_id", d.EndpointID,
						"fence_token", d.FenceToken,
					)
					deliveryCancel()
					return
				}
			}
		}
	}()

	attempt, retryAfter, interrupted := e.executeHTTPDelivery(deliveryCtx, d)
	hbCancel()
	hbWG.Wait()

	if leaseLost.Load() {
		return "fence_lost", false, nil, nil
	}

	if interrupted {
		relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = e.store.ReleaseInterruptedDelivery(relCtx, d.ID, e.cfg.WorkerID, d.FenceToken, "worker shutdown interrupted delivery")
		cancel()
		return "interrupted", false, nil, nil
	}

	e.metrics.DeliveryDuration.WithLabelValues(string(attempt.Outcome)).Observe(float64(attempt.DurationMS) / 1000.0)
	e.metrics.AttemptsTotal.WithLabelValues(string(attempt.Outcome), statusClass(attempt.HTTPStatus)).Inc()

	if attempt.Outcome == domain.OutcomeSucceeded {
		hasMore, nextWait, err = e.store.CompleteDeliverySuccess(ctx, d.ID, e.cfg.WorkerID, d.FenceToken, attempt)
		if errors.Is(err, postgres.ErrFenceLost) {
			e.logger.Warn("fenced out on delivery success commit", "delivery_id", d.ID, "fence_token", d.FenceToken)
			return "fence_lost", false, nil, nil
		}
		if err != nil {
			return "", false, nil, err
		}
		e.metrics.DeliveriesTotal.WithLabelValues("succeeded").Inc()
		e.logger.Info("webhook delivered",
			"delivery_id", d.ID,
			"event_id", d.EventID,
			"endpoint_id", d.EndpointID,
			"sequence_num", d.SequenceNum,
			"attempt", attempt.AttemptNumber,
			"duration_ms", attempt.DurationMS,
		)
		return "succeeded", hasMore, nextWait, nil
	}

	var nextStatus domain.DeliveryStatus
	var nextAttemptAt time.Time

	if attempt.Outcome == domain.OutcomePermanentFailure || attempt.AttemptNumber > d.MaxRetries {
		nextStatus = domain.StatusDLQ
		nextAttemptAt = time.Now()
		e.metrics.DeliveriesTotal.WithLabelValues("dlq").Inc()
		e.logger.Warn("delivery moved to dead letter queue",
			"delivery_id", d.ID,
			"event_id", d.EventID,
			"endpoint_id", d.EndpointID,
			"attempt", attempt.AttemptNumber,
			"error", attempt.ErrorMessage,
		)
	} else {
		nextStatus = domain.StatusRetrying
		delay := CalculateBackoff(attempt.AttemptNumber, e.cfg.BaseRetryDelay, e.cfg.MaxRetryDelay, retryAfter)
		nextAttemptAt = time.Now().Add(delay)
		e.metrics.RetriesScheduled.WithLabelValues(classifyRetryReason(attempt)).Inc()
		e.logger.Info("delivery scheduled for retry",
			"delivery_id", d.ID,
			"event_id", d.EventID,
			"endpoint_id", d.EndpointID,
			"attempt", attempt.AttemptNumber,
			"max_retries", d.MaxRetries,
			"retry_in_ms", delay.Milliseconds(),
			"error", attempt.ErrorMessage,
		)
	}

	hasMore, err = e.store.CompleteDeliveryFailure(ctx, d.ID, e.cfg.WorkerID, d.FenceToken, attempt, nextStatus, nextAttemptAt)
	if errors.Is(err, postgres.ErrFenceLost) {
		e.logger.Warn("fenced out on delivery failure commit", "delivery_id", d.ID, "fence_token", d.FenceToken)
		return "fence_lost", false, nil, nil
	}
	if err != nil {
		return "", false, nil, err
	}

	if nextStatus == domain.StatusRetrying {
		return "retrying", false, &nextAttemptAt, nil
	}
	return "dlq", hasMore, nil, nil
}

func (e *Engine) executeHTTPDelivery(ctx context.Context, d *domain.Delivery) (domain.DeliveryAttempt, *time.Duration, bool) {
	startedAt := time.Now()
	attemptNum := d.AttemptCount + 1

	timeout := time.Duration(d.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = e.cfg.DefaultTimeout
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	sigHeader, tsStr := signature.Sign(d.Payload, d.Secret, startedAt)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, d.URL, bytes.NewReader(d.Payload))
	if err != nil {
		finished := time.Now()
		return domain.DeliveryAttempt{
			ID:            crypto.NewID("att"),
			DeliveryID:    d.ID,
			EventID:       d.EventID,
			CustomerID:    d.CustomerID,
			EndpointID:    d.EndpointID,
			AttemptNumber: attemptNum,
			WorkerID:      e.cfg.WorkerID,
			ErrorMessage:  fmt.Sprintf("invalid endpoint url or request: %v", err),
			DurationMS:    finished.Sub(startedAt).Milliseconds(),
			Outcome:       domain.OutcomePermanentFailure,
			StartedAt:     startedAt,
			FinishedAt:    finished,
		}, nil, false
	}

	headers := map[string]string{
		"Content-Type":             "application/json",
		"User-Agent":               "WebhookDeliveryService/1.0",
		signature.HeaderEventID:    d.EventID,
		signature.HeaderDeliveryID: d.ID,
		signature.HeaderEventType:  d.EventType,
		signature.HeaderTimestamp:  tsStr,
		signature.HeaderSignature:  sigHeader,
		signature.HeaderAttempt:    strconv.Itoa(attemptNum),
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := e.httpClient.Do(req)
	finished := time.Now()
	durationMS := finished.Sub(startedAt).Milliseconds()

	attempt := domain.DeliveryAttempt{
		ID:             crypto.NewID("att"),
		DeliveryID:     d.ID,
		EventID:        d.EventID,
		CustomerID:     d.CustomerID,
		EndpointID:     d.EndpointID,
		AttemptNumber:  attemptNum,
		WorkerID:       e.cfg.WorkerID,
		RequestHeaders: headers,
		DurationMS:     durationMS,
		StartedAt:      startedAt,
		FinishedAt:     finished,
	}

	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return attempt, nil, true
		}
		attempt.Outcome = domain.OutcomeRetryableFailure
		attempt.ErrorMessage = err.Error()
		return attempt, nil, false
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	status := resp.StatusCode
	attempt.HTTPStatus = &status
	attempt.ResponseBody = string(bodyBytes)

	if status >= 200 && status < 300 {
		attempt.Outcome = domain.OutcomeSucceeded
		return attempt, nil, false
	}

	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
	if status == http.StatusTooManyRequests || status == http.StatusRequestTimeout || status >= 500 {
		attempt.Outcome = domain.OutcomeRetryableFailure
		attempt.ErrorMessage = fmt.Sprintf("endpoint returned HTTP %d", status)
		return attempt, retryAfter, false
	}

	// Non-retryable 4xx client error (400, 401, 403, 404, 410, etc.).
	attempt.Outcome = domain.OutcomePermanentFailure
	attempt.ErrorMessage = fmt.Sprintf("permanent client error HTTP %d", status)
	return attempt, nil, false
}

// CalculateBackoff computes exponential backoff with jitter, honoring Retry-After when larger.
func CalculateBackoff(attempt int, baseDelay, maxDelay time.Duration, retryAfter *time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if baseDelay <= 0 {
		baseDelay = time.Second
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}

	mult := math.Pow(2, float64(attempt-1))
	backoffFloat := float64(baseDelay) * mult
	if backoffFloat > float64(maxDelay) {
		backoffFloat = float64(maxDelay)
	}
	// Apply +/- 20% jitter
	jitterFactor := 0.8 + rand.Float64()*0.4
	delay := time.Duration(backoffFloat * jitterFactor)
	if delay > maxDelay {
		delay = maxDelay
	}

	if retryAfter != nil && *retryAfter > delay {
		capped := *retryAfter
		if capped > maxDelay*2 {
			capped = maxDelay * 2
		}
		return capped
	}
	return delay
}

func parseRetryAfter(val string) *time.Duration {
	if val == "" {
		return nil
	}
	if secs, err := strconv.Atoi(val); err == nil && secs >= 0 {
		d := time.Duration(secs) * time.Second
		return &d
	}
	if t, err := http.ParseTime(val); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return &d
	}
	return nil
}

func statusClass(code *int) string {
	if code == nil {
		return "network_error"
	}
	switch {
	case *code >= 200 && *code < 300:
		return "2xx"
	case *code == 429:
		return "429"
	case *code >= 400 && *code < 500:
		return "4xx"
	case *code >= 500:
		return "5xx"
	default:
		return "other"
	}
}

func classifyRetryReason(a domain.DeliveryAttempt) string {
	if a.HTTPStatus == nil {
		return "network_or_timeout"
	}
	if *a.HTTPStatus == http.StatusTooManyRequests {
		return "rate_limit_429"
	}
	if *a.HTTPStatus >= 500 {
		return "http_5xx"
	}
	return "other"
}
