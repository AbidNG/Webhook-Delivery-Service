package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/apple/webhook-delivery-service/internal/config"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/apple/webhook-delivery-service/pkg/signature"
)

func TestCalculateBackoff(t *testing.T) {
	base := 1 * time.Second
	maxDelay := 10 * time.Second

	d1 := CalculateBackoff(1, base, maxDelay, nil)
	if d1 < 800*time.Millisecond || d1 > 1200*time.Millisecond {
		t.Fatalf("attempt 1 backoff out of jitter range [0.8s, 1.2s]: %v", d1)
	}

	d3 := CalculateBackoff(3, base, maxDelay, nil)
	if d3 < 3200*time.Millisecond || d3 > 4800*time.Millisecond {
		t.Fatalf("attempt 3 backoff out of jitter range [3.2s, 4.8s]: %v", d3)
	}

	d10 := CalculateBackoff(10, base, maxDelay, nil)
	if d10 > maxDelay {
		t.Fatalf("attempt 10 exceeded maxDelay %v: %v", maxDelay, d10)
	}

	ra := 7 * time.Second
	dRA := CalculateBackoff(1, base, maxDelay, &ra)
	if dRA != 7*time.Second {
		t.Fatalf("expected Retry-After 7s to be honored, got %v", dRA)
	}
}

func TestExecuteHTTPDeliveryOutcomes(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := NewEngine(config.Load(), nil, nil, nil, logger)

	secret := "whsec_unit_test_secret"
	payload := json.RawMessage(`{"payment_id":"pay_1","amount":500}`)

	t.Run("200 OK with valid HMAC signature", func(t *testing.T) {
		var verifiedErr error
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			verifiedErr = signature.Verify(r.Header.Get(signature.HeaderSignature), body, secret, signature.DefaultTolerance)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		d := &domain.Delivery{
			ID: "del_1", EventID: "evt_1", CustomerID: "cust_1", EndpointID: "ep_1",
			EventType: "payment.success", Payload: payload, URL: srv.URL, Secret: secret, TimeoutMS: 2000,
		}
		att, _, interrupted := eng.executeHTTPDelivery(context.Background(), d)
		if interrupted {
			t.Fatal("did not expect interrupted")
		}
		if verifiedErr != nil {
			t.Fatalf("signature verification at receiver failed: %v", verifiedErr)
		}
		if att.Outcome != domain.OutcomeSucceeded {
			t.Fatalf("expected succeeded, got %s (%s)", att.Outcome, att.ErrorMessage)
		}
	})

	t.Run("500 triggers retryable failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		d := &domain.Delivery{
			ID: "del_2", EventID: "evt_2", CustomerID: "cust_1", EndpointID: "ep_1",
			EventType: "payment.success", Payload: payload, URL: srv.URL, Secret: secret, TimeoutMS: 2000,
		}
		att, _, _ := eng.executeHTTPDelivery(context.Background(), d)
		if att.Outcome != domain.OutcomeRetryableFailure {
			t.Fatalf("expected retryable_failure, got %s", att.Outcome)
		}
	})

	t.Run("429 honors Retry-After", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		d := &domain.Delivery{
			ID: "del_3", EventID: "evt_3", CustomerID: "cust_1", EndpointID: "ep_1",
			EventType: "payment.success", Payload: payload, URL: srv.URL, Secret: secret, TimeoutMS: 2000,
		}
		att, ra, _ := eng.executeHTTPDelivery(context.Background(), d)
		if att.Outcome != domain.OutcomeRetryableFailure {
			t.Fatalf("expected retryable_failure, got %s", att.Outcome)
		}
		if ra == nil || *ra != 3*time.Second {
			t.Fatalf("expected Retry-After 3s, got %v", ra)
		}
	})

	t.Run("400 triggers permanent failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		d := &domain.Delivery{
			ID: "del_4", EventID: "evt_4", CustomerID: "cust_1", EndpointID: "ep_1",
			EventType: "payment.success", Payload: payload, URL: srv.URL, Secret: secret, TimeoutMS: 2000,
		}
		att, _, _ := eng.executeHTTPDelivery(context.Background(), d)
		if att.Outcome != domain.OutcomePermanentFailure {
			t.Fatalf("expected permanent_failure, got %s", att.Outcome)
		}
	})

	t.Run("endpoint timeout triggers retryable failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(300 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		d := &domain.Delivery{
			ID: "del_5", EventID: "evt_5", CustomerID: "cust_1", EndpointID: "ep_1",
			EventType: "payment.success", Payload: payload, URL: srv.URL, Secret: secret, TimeoutMS: 50,
		}
		att, _, interrupted := eng.executeHTTPDelivery(context.Background(), d)
		if interrupted {
			t.Fatal("timeout should not look like shutdown interruption")
		}
		if att.Outcome != domain.OutcomeRetryableFailure {
			t.Fatalf("expected retryable_failure on timeout, got %s", att.Outcome)
		}
	})
}
