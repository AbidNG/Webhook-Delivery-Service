package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/webhook-delivery-service/internal/api"
	"github.com/apple/webhook-delivery-service/internal/config"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/apple/webhook-delivery-service/internal/metrics"
	redisqueue "github.com/apple/webhook-delivery-service/internal/queue/redis"
	"github.com/apple/webhook-delivery-service/internal/storage/postgres"
	"github.com/apple/webhook-delivery-service/internal/worker"
	"github.com/apple/webhook-delivery-service/pkg/signature"
	"github.com/prometheus/client_golang/prometheus"
)

type testEnv struct {
	cfg     config.Config
	store   *postgres.Store
	queue   *redisqueue.Queue
	apiSrv  *httptest.Server
	metrics *metrics.Metrics
	logger  *slog.Logger
}

func setupEnv(t *testing.T) *testEnv {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION") != "1" {
		t.Skip("set RUN_INTEGRATION=1 to run integration tests against Postgres and Redis")
	}

	ctx := context.Background()
	cfg := config.Load()
	if v := os.Getenv("TEST_DATABASE_URL"); v != "" {
		cfg.DatabaseURL = v
	}
	if v := os.Getenv("TEST_REDIS_ADDR"); v != "" {
		cfg.RedisAddr = v
	}

	// Unique stream & retry ZSET per test run so parallel/repeat runs stay isolated.
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cfg.StreamName = "webhook:test:stream:" + suffix
	cfg.ConsumerGroup = "webhook-test-group-" + suffix
	cfg.RetryZSetName = "webhook:test:retry:" + suffix
	cfg.BaseRetryDelay = 150 * time.Millisecond
	cfg.MaxRetryDelay = 600 * time.Millisecond
	cfg.RetryPollInterval = 50 * time.Millisecond
	cfg.SweeperInterval = 300 * time.Millisecond
	cfg.LeaseDuration = 1500 * time.Millisecond
	cfg.LockTTL = 2000 * time.Millisecond
	cfg.ClaimIdleDuration = 800 * time.Millisecond
	cfg.WorkerConcurrency = 8

	store, err := postgres.New(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	if err := store.RunMigrations(ctx); err != nil {
		t.Fatalf("run migrations: %v", err)
	}

	// Clean tables for deterministic test state.
	_, err = store.Pool().Exec(ctx, `TRUNCATE TABLE delivery_attempts, deliveries, events, endpoints, customers CASCADE`)
	if err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	queue, err := redisqueue.New(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB, cfg.StreamName, cfg.ConsumerGroup, cfg.RetryZSetName)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	srv := api.NewServer(cfg, store, queue, m, logger)
	httpSrv := httptest.NewServer(srv.Handler())

	t.Cleanup(func() {
		httpSrv.Close()
		_ = queue.Close()
		store.Close()
	})

	return &testEnv{
		cfg:     cfg,
		store:   store,
		queue:   queue,
		apiSrv:  httpSrv,
		metrics: m,
		logger:  logger,
	}
}

func (e *testEnv) startWorker(t *testing.T, workerID string) context.CancelFunc {
	t.Helper()
	wCfg := e.cfg
	wCfg.WorkerID = workerID
	eng := worker.NewEngine(wCfg, e.store, e.queue, e.metrics, e.logger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = eng.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return func() {
		cancel()
		<-done
	}
}

func (e *testEnv) createCustomer(t *testing.T, name string) (custID string, apiKey string) {
	t.Helper()
	resp := doJSON(t, http.MethodPost, e.apiSrv.URL+"/v1/customers", map[string]any{"name": name}, map[string]string{
		"X-Admin-Key": e.cfg.AdminAPIKey,
	}, http.StatusCreated)
	cust := resp["customer"].(map[string]any)
	return cust["id"].(string), resp["api_key"].(string)
}

func (e *testEnv) createEndpoint(t *testing.T, apiKey, url string, maxRetries, timeoutMS int) (epID, secret string) {
	t.Helper()
	resp := doJSON(t, http.MethodPost, e.apiSrv.URL+"/v1/endpoints", map[string]any{
		"url":         url,
		"max_retries": maxRetries,
		"timeout_ms":  timeoutMS,
	}, map[string]string{"X-API-Key": apiKey}, http.StatusCreated)
	ep := resp["endpoint"].(map[string]any)
	return ep["id"].(string), ep["secret"].(string)
}

func (e *testEnv) sendEvent(t *testing.T, apiKey, eventType string, payload map[string]any, idemKey string, expectedStatus int) (eventID, deliveryID string) {
	t.Helper()
	headers := map[string]string{"X-API-Key": apiKey}
	if idemKey != "" {
		headers["Idempotency-Key"] = idemKey
	}
	resp := doJSON(t, http.MethodPost, e.apiSrv.URL+"/v1/events", map[string]any{
		"event_type": eventType,
		"payload":    payload,
	}, headers, expectedStatus)
	ev := resp["event"].(map[string]any)
	dels := resp["deliveries"].([]any)
	if len(dels) > 0 {
		deliveryID = dels[0].(map[string]any)["id"].(string)
	}
	return ev["id"].(string), deliveryID
}

func (e *testEnv) waitDeliveryStatus(t *testing.T, apiKey, deliveryID string, target domain.DeliveryStatus, timeout time.Duration) (domain.Delivery, []domain.DeliveryAttempt) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		d, attempts, err := e.store.GetDeliveryWithAttempts(context.Background(), "", deliveryID)
		if err == nil && d.Status == target {
			return *d, attempts
		}
		time.Sleep(50 * time.Millisecond)
	}
	d, attempts, _ := e.store.GetDeliveryWithAttempts(context.Background(), "", deliveryID)
	t.Fatalf("timed out waiting for delivery %s to reach %s (current: %v, attempts: %d)", deliveryID, target, d, len(attempts))
	return domain.Delivery{}, nil
}

func doJSON(t *testing.T, method, url string, body any, headers map[string]string, expectedStatus int) map[string]any {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != expectedStatus {
		t.Fatalf("%s %s expected HTTP %d, got %d: %s", method, url, expectedStatus, resp.StatusCode, string(raw))
	}
	var out map[string]any
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func TestIntegration_AllScenarios(t *testing.T) {
	t.Run("1_successful_delivery_and_hmac_verification", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")

		var verified atomic.Bool
		var gotEventID atomic.Value
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			secret := r.URL.Query().Get("s")
			if err := signature.Verify(r.Header.Get(signature.HeaderSignature), body, secret, signature.DefaultTolerance); err == nil {
				verified.Store(true)
			}
			gotEventID.Store(r.Header.Get(signature.HeaderEventID))
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "acme")
		epID, secret := env.createEndpoint(t, apiKey, receiver.URL, 3, 2000)
		// Update URL with secret query param for test receiver check
		_, _ = env.store.Pool().Exec(context.Background(), `UPDATE endpoints SET url = $1 WHERE id = $2`, receiver.URL+"?s="+secret, epID)

		evID, delID := env.sendEvent(t, apiKey, "payment.success", map[string]any{"amount": 100}, "", http.StatusCreated)
		d, attempts := env.waitDeliveryStatus(t, apiKey, delID, domain.StatusSucceeded, 5*time.Second)

		if !verified.Load() {
			t.Fatal("receiver failed HMAC verification")
		}
		if gotEventID.Load() != evID {
			t.Fatalf("expected event header %s, got %v", evID, gotEventID.Load())
		}
		if d.AttemptCount != 1 || len(attempts) != 1 {
			t.Fatalf("expected 1 attempt, got %d / %d", d.AttemptCount, len(attempts))
		}
	})

	t.Run("2_http_500_retries_and_dlq_then_manual_replay", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")

		var failMode atomic.Bool
		failMode.Store(true)
		var hits atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if failMode.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("internal failure"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("recovered"))
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "beta")
		_, _ = env.createEndpoint(t, apiKey, receiver.URL, 2, 2000) // 1 initial + 2 retries = 3 attempts

		_, delID := env.sendEvent(t, apiKey, "order.created", map[string]any{"order": 1}, "", http.StatusCreated)
		d, attempts := env.waitDeliveryStatus(t, apiKey, delID, domain.StatusDLQ, 8*time.Second)

		if d.AttemptCount != 3 || len(attempts) != 3 {
			t.Fatalf("expected 3 attempts before DLQ, got %d", len(attempts))
		}

		// Fix receiver and manually replay the delivery
		failMode.Store(false)
		doJSON(t, http.MethodPost, fmt.Sprintf("%s/v1/deliveries/%s/replay", env.apiSrv.URL, delID), nil, map[string]string{
			"X-API-Key": apiKey,
		}, http.StatusOK)

		d2, attempts2 := env.waitDeliveryStatus(t, apiKey, delID, domain.StatusSucceeded, 5*time.Second)
		if d2.AttemptCount != 4 || len(attempts2) != 4 {
			t.Fatalf("expected preserved attempt history (4 total attempts), got %d", len(attempts2))
		}
	})

	t.Run("3_automatic_retry_on_flaky_and_timeout", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")

		var count atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := count.Add(1)
			if n == 1 {
				// First attempt times out
				time.Sleep(250 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
				return
			}
			if n == 2 {
				// Second attempt returns 503
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "gamma")
		_, _ = env.createEndpoint(t, apiKey, receiver.URL, 3, 100) // 100ms timeout

		_, delID := env.sendEvent(t, apiKey, "user.updated", map[string]any{"user": "u1"}, "", http.StatusCreated)
		d, attempts := env.waitDeliveryStatus(t, apiKey, delID, domain.StatusSucceeded, 8*time.Second)

		if d.AttemptCount != 3 || len(attempts) != 3 {
			t.Fatalf("expected 3 attempts (timeout -> 503 -> 200), got %d", len(attempts))
		}
	})

	t.Run("4_slow_customer_does_not_block_fast_customer", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")
		env.startWorker(t, "w2")

		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(1500 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))
		defer slowSrv.Close()

		fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer fastSrv.Close()

		_, slowKey := env.createCustomer(t, "slow-corp")
		_, fastKey := env.createCustomer(t, "fast-corp")
		_, _ = env.createEndpoint(t, slowKey, slowSrv.URL, 2, 3000)
		_, _ = env.createEndpoint(t, fastKey, fastSrv.URL, 2, 2000)

		// Enqueue 3 slow events (~4.5s total if serialized)
		for i := 0; i < 3; i++ {
			env.sendEvent(t, slowKey, "slow.event", map[string]any{"i": i}, "", http.StatusCreated)
		}

		// Now enqueue a fast customer event; it must finish well under 800ms!
		start := time.Now()
		_, fastDelID := env.sendEvent(t, fastKey, "fast.event", map[string]any{"fast": true}, "", http.StatusCreated)
		env.waitDeliveryStatus(t, fastKey, fastDelID, domain.StatusSucceeded, 1500*time.Millisecond)
		if elapsed := time.Since(start); elapsed > 1000*time.Millisecond {
			t.Fatalf("fast customer took %v, blocked by slow customer!", elapsed)
		}
	})

	t.Run("5_strict_per_endpoint_ordering_even_with_retry_and_multiple_workers", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")
		env.startWorker(t, "w2")

		var mu sync.Mutex
		var receivedOrder []int
		var failedSeq3 atomic.Bool

		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Seq int `json:"seq"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			// Fail seq=3 once to verify retries do NOT let seq=4..10 overtake seq=3!
			if body.Seq == 3 && !failedSeq3.Swap(true) {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			receivedOrder = append(receivedOrder, body.Seq)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "ordered-corp")
		_, _ = env.createEndpoint(t, apiKey, receiver.URL, 4, 2000)

		const total = 10
		delIDs := make([]string, total)
		for i := 1; i <= total; i++ {
			_, delID := env.sendEvent(t, apiKey, "ledger.entry", map[string]any{"seq": i}, "", http.StatusCreated)
			delIDs[i-1] = delID
		}

		for _, id := range delIDs {
			env.waitDeliveryStatus(t, apiKey, id, domain.StatusSucceeded, 10*time.Second)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(receivedOrder) != total {
			t.Fatalf("expected %d deliveries, got %d: %v", total, len(receivedOrder), receivedOrder)
		}
		for i := 0; i < total; i++ {
			if receivedOrder[i] != i+1 {
				t.Fatalf("ordering violated! expected %d at pos %d, got sequence %v", i+1, i, receivedOrder)
			}
		}
	})

	t.Run("6_idempotency_deduplication", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")

		var receivedCount atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedCount.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "idem-corp")
		_, _ = env.createEndpoint(t, apiKey, receiver.URL, 2, 2000)

		ev1, del1 := env.sendEvent(t, apiKey, "payment.success", map[string]any{"tx": "abc"}, "idem-key-001", http.StatusCreated)
		ev2, del2 := env.sendEvent(t, apiKey, "payment.success", map[string]any{"tx": "abc"}, "idem-key-001", http.StatusOK)

		if ev1 != ev2 || del1 != del2 {
			t.Fatalf("expected identical event/delivery IDs on idempotent retry, got (%s,%s) vs (%s,%s)", ev1, del1, ev2, del2)
		}
		env.waitDeliveryStatus(t, apiKey, del1, domain.StatusSucceeded, 5*time.Second)
		time.Sleep(200 * time.Millisecond)
		if receivedCount.Load() != 1 {
			t.Fatalf("expected exactly 1 webhook delivered, got %d", receivedCount.Load())
		}
	})

	t.Run("7_worker_crash_recovery_via_expired_lease_and_restart", func(t *testing.T) {
		env := setupEnv(t)

		var receivedCount atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedCount.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "crash-corp")
		epID, _ := env.createEndpoint(t, apiKey, receiver.URL, 3, 2000)

		// Do NOT start workers yet. Send an event, then simulate a crashed worker holding an expired lease
		// AND leaving a message in Redis Stream PEL.
		_, delID := env.sendEvent(t, apiKey, "crash.test", map[string]any{"recover": true}, "", http.StatusCreated)

		// Simulate crashed-worker-dead claiming the delivery and dying before finishing.
		claim, err := env.store.ClaimHeadOfLineDelivery(context.Background(), epID, "crashed-worker-dead", 200*time.Millisecond)
		if err != nil || claim.Delivery == nil {
			t.Fatalf("simulate claim failed: %v", err)
		}
		// Consume stream message under crashed-worker-dead without XACK to leave it in PEL too.
		_, _ = env.queue.ReadBatch(context.Background(), "crashed-worker-dead", 10, 100*time.Millisecond)

		// Wait past the 200ms simulated lease expiration, then start a new worker!
		time.Sleep(300 * time.Millisecond)
		env.startWorker(t, "recovered-worker")

		d, attempts := env.waitDeliveryStatus(t, apiKey, delID, domain.StatusSucceeded, 8*time.Second)
		if receivedCount.Load() != 1 {
			t.Fatalf("expected 1 delivery after recovery, got %d", receivedCount.Load())
		}
		if len(attempts) < 2 || attempts[0].Outcome != domain.OutcomeWorkerInterrupted {
			t.Fatalf("expected first attempt recorded as worker_interrupted, got %+v (delivery=%+v)", attempts, d)
		}
	})

	t.Run("8_high_concurrency_burst", func(t *testing.T) {
		env := setupEnv(t)
		env.startWorker(t, "w1")
		env.startWorker(t, "w2")

		var received atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		const numCustomers = 5
		const eventsPerCust = 20
		keys := make([]string, numCustomers)
		for i := 0; i < numCustomers; i++ {
			_, k := env.createCustomer(t, fmt.Sprintf("burst-%d", i))
			_, _ = env.createEndpoint(t, k, receiver.URL, 2, 2000)
			keys[i] = k
		}

		var wg sync.WaitGroup
		for c := 0; c < numCustomers; c++ {
			for j := 0; j < eventsPerCust; j++ {
				wg.Add(1)
				go func(apiKey string, seq int) {
					defer wg.Done()
					env.sendEvent(t, apiKey, "burst.event", map[string]any{"n": seq}, "", http.StatusCreated)
				}(keys[c], j)
			}
		}
		wg.Wait()

		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			stats, err := env.store.GetDashboardStats(context.Background())
			if err == nil && stats.SucceededDeliveries >= numCustomers*eventsPerCust {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}

		stats, err := env.store.GetDashboardStats(context.Background())
		if err != nil {
			t.Fatalf("get stats: %v", err)
		}
		if stats.SucceededDeliveries != numCustomers*eventsPerCust {
			t.Fatalf("expected %d succeeded deliveries, got %d", numCustomers*eventsPerCust, stats.SucceededDeliveries)
		}
	})

	t.Run("9_ordering_and_fencing_under_lease_expiry", func(t *testing.T) {
		env := setupEnv(t)

		var mu sync.Mutex
		var deliveredSeqs []int
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Seq int `json:"seq"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			deliveredSeqs = append(deliveredSeqs, body.Seq)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "fence-corp")
		epID, _ := env.createEndpoint(t, apiKey, receiver.URL, 3, 2000)

		// Enqueue seq 1 and seq 2 while no worker is running.
		_, del1 := env.sendEvent(t, apiKey, "fence.test", map[string]any{"seq": 1}, "", http.StatusCreated)
		_, del2 := env.sendEvent(t, apiKey, "fence.test", map[string]any{"seq": 2}, "", http.StatusCreated)

		// Simulate stale worker claiming seq 1 with a short 200ms lease and stalling.
		staleClaim, err := env.store.ClaimHeadOfLineDelivery(context.Background(), epID, "stale-worker", 200*time.Millisecond)
		if err != nil || staleClaim.Delivery == nil {
			t.Fatalf("stale claim failed: %v", err)
		}
		staleFence := staleClaim.Delivery.FenceToken

		// Wait until stale lease expires, then start a healthy worker.
		time.Sleep(300 * time.Millisecond)
		env.startWorker(t, "live-worker")

		env.waitDeliveryStatus(t, apiKey, del1, domain.StatusSucceeded, 8*time.Second)
		env.waitDeliveryStatus(t, apiKey, del2, domain.StatusSucceeded, 8*time.Second)

		// Now stale worker wakes up and tries to commit with its old fence token (even using same worker ID or old token).
		status200 := 200
		_, _, fenceErr := env.store.CompleteDeliverySuccess(context.Background(), del1, "stale-worker", staleFence, domain.DeliveryAttempt{
			DeliveryID: del1, EventID: staleClaim.Delivery.EventID, CustomerID: staleClaim.Delivery.CustomerID,
			EndpointID: epID, AttemptNumber: 99, WorkerID: "stale-worker", HTTPStatus: &status200,
			Outcome: domain.OutcomeSucceeded, StartedAt: time.Now(), FinishedAt: time.Now(),
		})
		if !errors.Is(fenceErr, postgres.ErrFenceLost) {
			t.Fatalf("expected ErrFenceLost for stale worker commit, got %v", fenceErr)
		}

		// Also verify ExtendLease fails for the stale fence token.
		extended, extErr := env.store.ExtendLease(context.Background(), del1, "stale-worker", staleFence, 5*time.Second)
		if extErr != nil || extended {
			t.Fatalf("expected ExtendLease=false for stale worker, got extended=%v err=%v", extended, extErr)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(deliveredSeqs) != 2 || deliveredSeqs[0] != 1 || deliveredSeqs[1] != 2 {
			t.Fatalf("expected strict ordering [1, 2], got %v", deliveredSeqs)
		}
	})

	t.Run("10_duplicate_delivery_receiver_idempotency", func(t *testing.T) {
		env := setupEnv(t)

		var httpHits atomic.Int32
		var sideEffects atomic.Int32
		var mu sync.Mutex
		seenDeliveryIDs := make(map[string]bool)
		var deliveryIDsSeen []string

		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpHits.Add(1)
			delIDHeader := r.Header.Get(signature.HeaderDeliveryID)
			mu.Lock()
			deliveryIDsSeen = append(deliveryIDsSeen, delIDHeader)
			if !seenDeliveryIDs[delIDHeader] {
				seenDeliveryIDs[delIDHeader] = true
				sideEffects.Add(1) // Side effect executed once per X-Webhook-Delivery-Id
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "at-least-once-corp")
		epID, _ := env.createEndpoint(t, apiKey, receiver.URL, 3, 2000)

		_, delID := env.sendEvent(t, apiKey, "payment.captured", map[string]any{"amount": 5000}, "", http.StatusCreated)

		// Worker-1 claims delivery, sends HTTP POST, receiver returns 200 OK,
		// and Worker-1 crashes BEFORE committing CompleteDeliverySuccess to Postgres!
		claim, err := env.store.ClaimHeadOfLineDelivery(context.Background(), epID, "worker-crash-after-http", 200*time.Millisecond)
		if err != nil || claim.Delivery == nil {
			t.Fatalf("claim failed: %v", err)
		}
		req, _ := http.NewRequest(http.MethodPost, receiver.URL, bytes.NewReader(claim.Delivery.Payload))
		req.Header.Set(signature.HeaderEventID, claim.Delivery.EventID)
		req.Header.Set(signature.HeaderDeliveryID, claim.Delivery.ID)
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("direct post failed: %v", err)
		}
		resp.Body.Close()

		// Simulate crash before DB commit; wait for lease expiry then start Worker-2.
		time.Sleep(300 * time.Millisecond)
		env.startWorker(t, "worker-2-recovery")

		env.waitDeliveryStatus(t, apiKey, delID, domain.StatusSucceeded, 8*time.Second)

		if httpHits.Load() != 2 {
			t.Fatalf("expected 2 at-least-once HTTP deliveries, got %d", httpHits.Load())
		}
		if sideEffects.Load() != 1 {
			t.Fatalf("expected idempotent receiver to apply side effect exactly once, got %d", sideEffects.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(deliveryIDsSeen) != 2 || deliveryIDsSeen[0] != delID || deliveryIDsSeen[1] != delID {
			t.Fatalf("expected identical X-Webhook-Delivery-Id across redelivery, got %v", deliveryIDsSeen)
		}
	})

	t.Run("11_redis_flushall_and_postgres_outbox_recovery", func(t *testing.T) {
		env := setupEnv(t)

		var received atomic.Int32
		receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer receiver.Close()

		_, apiKey := env.createCustomer(t, "redis-wipe-corp")
		_, _ = env.createEndpoint(t, apiKey, receiver.URL, 3, 2000)

		const nEvents = 5
		delIDs := make([]string, nEvents)
		for i := 0; i < nEvents; i++ {
			_, delIDs[i] = env.sendEvent(t, apiKey, "outbox.test", map[string]any{"i": i}, "", http.StatusCreated)
		}

		// Wipe Redis completely (simulating Redis crash without persistence) AFTER API accepted events.
		if err := env.queue.Client().FlushAll(context.Background()).Err(); err != nil {
			t.Fatalf("redis flushall: %v", err)
		}

		// Start worker after Redis wipe; worker must recreate consumer group on NOGROUP
		// and recover all 5 pending deliveries via PostgreSQL FindDueEndpoints outbox sweeper.
		env.startWorker(t, "outbox-worker")

		for _, id := range delIDs {
			env.waitDeliveryStatus(t, apiKey, id, domain.StatusSucceeded, 10*time.Second)
		}
		if received.Load() != nEvents {
			t.Fatalf("expected all %d events delivered after Redis wipe, got %d", nEvents, received.Load())
		}
	})
}
