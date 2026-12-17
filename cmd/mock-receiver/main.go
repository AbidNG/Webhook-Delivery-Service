package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/apple/webhook-delivery-service/pkg/signature"
)

type ReceivedWebhook struct {
	Path        string          `json:"path"`
	EventID     string          `json:"event_id"`
	DeliveryID  string          `json:"delivery_id"`
	EventType   string          `json:"event_type"`
	Attempt     string          `json:"attempt"`
	Signature   string          `json:"signature"`
	Timestamp   string          `json:"timestamp"`
	Verified    *bool           `json:"verified,omitempty"`
	Payload     json.RawMessage `json:"payload"`
	StatusSent  int             `json:"status_sent"`
	ReceivedAt  time.Time       `json:"received_at"`
}

type Receiver struct {
	mu          sync.Mutex
	records     []ReceivedWebhook
	flakyCounts map[string]int
	logger      *slog.Logger
}

func main() {
	addr := os.Getenv("MOCK_RECEIVER_ADDR")
	if addr == "" {
		addr = ":9095"
	}
	r := &Receiver{
		flakyCounts: make(map[string]int),
		logger:      slog.New(slog.NewJSONHandler(os.Stdout, nil)),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("POST /webhook/ok", r.handleOK)
	mux.HandleFunc("POST /webhook/slow", r.handleSlow)
	mux.HandleFunc("POST /webhook/fail", r.handleFail)
	mux.HandleFunc("POST /webhook/rate-limit", r.handleRateLimit)
	mux.HandleFunc("POST /webhook/flaky", r.handleFlaky)
	mux.HandleFunc("POST /webhook/bad", r.handleBad)
	mux.HandleFunc("GET /received", r.handleListReceived)
	mux.HandleFunc("POST /reset", r.handleReset)

	r.logger.Info("mock webhook receiver listening", "addr", addr)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		r.logger.Error("mock receiver failed", "error", err)
		os.Exit(1)
	}
}

func (r *Receiver) record(req *http.Request, body []byte, status int) {
	var verified *bool
	if secret := req.URL.Query().Get("secret"); secret != "" {
		ok := signature.Verify(req.Header.Get(signature.HeaderSignature), body, secret, signature.DefaultTolerance) == nil
		verified = &ok
	}

	rec := ReceivedWebhook{
		Path:       req.URL.Path,
		EventID:    req.Header.Get(signature.HeaderEventID),
		DeliveryID: req.Header.Get(signature.HeaderDeliveryID),
		EventType:  req.Header.Get(signature.HeaderEventType),
		Attempt:    req.Header.Get(signature.HeaderAttempt),
		Signature:  req.Header.Get(signature.HeaderSignature),
		Timestamp:  req.Header.Get(signature.HeaderTimestamp),
		Verified:   verified,
		Payload:    json.RawMessage(append([]byte(nil), body...)),
		StatusSent: status,
		ReceivedAt: time.Now(),
	}

	r.mu.Lock()
	r.records = append(r.records, rec)
	if len(r.records) > 5000 {
		r.records = r.records[len(r.records)-5000:]
	}
	r.mu.Unlock()
}

func (r *Receiver) handleOK(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	if secret := req.URL.Query().Get("secret"); secret != "" {
		if err := signature.Verify(req.Header.Get(signature.HeaderSignature), body, secret, signature.DefaultTolerance); err != nil {
			r.record(req, body, http.StatusUnauthorized)
			http.Error(w, "invalid signature: "+err.Error(), http.StatusUnauthorized)
			return
		}
	}
	r.record(req, body, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"received":true}`))
}

func (r *Receiver) handleSlow(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	delayMS := 3000
	if v, err := strconv.Atoi(req.URL.Query().Get("delay_ms")); err == nil && v >= 0 {
		delayMS = v
	}
	select {
	case <-time.After(time.Duration(delayMS) * time.Millisecond):
	case <-req.Context().Done():
		return
	}
	r.record(req, body, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"received":true,"slow":true}`))
}

func (r *Receiver) handleFail(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	r.record(req, body, http.StatusInternalServerError)
	http.Error(w, `{"error":"simulated 500 failure"}`, http.StatusInternalServerError)
}

func (r *Receiver) handleRateLimit(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	deliveryID := req.Header.Get(signature.HeaderDeliveryID)
	r.mu.Lock()
	r.flakyCounts["rl:"+deliveryID]++
	cnt := r.flakyCounts["rl:"+deliveryID]
	r.mu.Unlock()

	if cnt <= 1 {
		r.record(req, body, http.StatusTooManyRequests)
		w.Header().Set("Retry-After", "1")
		http.Error(w, `{"error":"rate limited"}`, http.StatusTooManyRequests)
		return
	}
	r.record(req, body, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"received":true,"after_rate_limit":true}`))
}

func (r *Receiver) handleFlaky(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	failCount := 2
	if v, err := strconv.Atoi(req.URL.Query().Get("fail_count")); err == nil && v >= 0 {
		failCount = v
	}
	deliveryID := req.Header.Get(signature.HeaderDeliveryID)
	r.mu.Lock()
	r.flakyCounts[deliveryID]++
	cnt := r.flakyCounts[deliveryID]
	r.mu.Unlock()

	if cnt <= failCount {
		r.record(req, body, http.StatusServiceUnavailable)
		http.Error(w, `{"error":"temporary upstream error"}`, http.StatusServiceUnavailable)
		return
	}
	r.record(req, body, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"received":true,"recovered":true}`))
}

func (r *Receiver) handleBad(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	r.record(req, body, http.StatusBadRequest)
	http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
}

func (r *Receiver) handleListReceived(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	cp := make([]ReceivedWebhook, len(r.records))
	copy(cp, r.records)
	r.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"count":   len(cp),
		"records": cp,
	})
}

func (r *Receiver) handleReset(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.records = nil
	r.flakyCounts = make(map[string]int)
	r.mu.Unlock()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"reset":true}`))
}
