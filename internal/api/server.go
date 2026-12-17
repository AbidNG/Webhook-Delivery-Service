package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/apple/webhook-delivery-service/internal/config"
	"github.com/apple/webhook-delivery-service/internal/domain"
	"github.com/apple/webhook-delivery-service/internal/metrics"
	redisqueue "github.com/apple/webhook-delivery-service/internal/queue/redis"
	"github.com/apple/webhook-delivery-service/internal/storage/postgres"
	"github.com/apple/webhook-delivery-service/web"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type contextKey string

const customerCtxKey contextKey = "customer"

type Server struct {
	cfg     config.Config
	store   *postgres.Store
	queue   *redisqueue.Queue
	metrics *metrics.Metrics
	logger  *slog.Logger
	mux     *http.ServeMux
}

func NewServer(
	cfg config.Config,
	store *postgres.Store,
	queue *redisqueue.Queue,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Server {
	s := &Server{
		cfg:     cfg,
		store:   store,
		queue:   queue,
		metrics: m,
		logger:  logger,
		mux:     http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.loggingMiddleware(s.mux)
}

func (s *Server) routes() {
	// Health & observability
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.Handle("GET /metrics", promhttp.Handler())

	// Built-in Monitoring Dashboard
	s.mux.HandleFunc("GET /", s.handleDashboardUI)
	s.mux.HandleFunc("GET /dashboard", s.handleDashboardUI)

	// Dashboard data endpoints
	s.mux.HandleFunc("GET /v1/dashboard/stats", s.handleDashboardStats)
	s.mux.HandleFunc("GET /v1/dashboard/events", s.handleDashboardEvents)
	s.mux.HandleFunc("GET /v1/dashboard/deliveries", s.handleDashboardDeliveries)
	s.mux.HandleFunc("GET /v1/dashboard/deliveries/{id}", s.handleDashboardDeliveryDetail)
	s.mux.HandleFunc("POST /v1/dashboard/deliveries/{id}/replay", s.handleDashboardReplayDelivery)

	// Admin customer management
	s.mux.Handle("POST /v1/customers", s.requireAdmin(http.HandlerFunc(s.handleCreateCustomer)))
	s.mux.Handle("GET /v1/customers", s.requireAdmin(http.HandlerFunc(s.handleListCustomers)))

	// Customer-authenticated APIs
	s.mux.Handle("POST /v1/endpoints", s.requireCustomer(http.HandlerFunc(s.handleCreateEndpoint)))
	s.mux.Handle("GET /v1/endpoints", s.requireCustomer(http.HandlerFunc(s.handleListEndpoints)))
	s.mux.Handle("GET /v1/endpoints/{id}", s.requireCustomer(http.HandlerFunc(s.handleGetEndpoint)))
	s.mux.Handle("PATCH /v1/endpoints/{id}", s.requireCustomer(http.HandlerFunc(s.handleUpdateEndpoint)))
	s.mux.Handle("DELETE /v1/endpoints/{id}", s.requireCustomer(http.HandlerFunc(s.handleDeleteEndpoint)))

	s.mux.Handle("POST /v1/events", s.requireCustomer(http.HandlerFunc(s.handleIngestEvent)))
	s.mux.Handle("GET /v1/events", s.requireCustomer(http.HandlerFunc(s.handleListEvents)))
	s.mux.Handle("GET /v1/events/{id}", s.requireCustomer(http.HandlerFunc(s.handleGetEvent)))
	s.mux.Handle("POST /v1/events/{id}/replay", s.requireCustomer(http.HandlerFunc(s.handleReplayEvent)))

	s.mux.Handle("GET /v1/deliveries", s.requireCustomer(http.HandlerFunc(s.handleListDeliveries)))
	s.mux.Handle("GET /v1/deliveries/{id}", s.requireCustomer(http.HandlerFunc(s.handleGetDelivery)))
	s.mux.Handle("POST /v1/deliveries/{id}/replay", s.requireCustomer(http.HandlerFunc(s.handleReplayDelivery)))

	s.mux.Handle("GET /v1/dlq", s.requireCustomer(http.HandlerFunc(s.handleListDLQ)))
	s.mux.Handle("POST /v1/dlq/replay", s.requireCustomer(http.HandlerFunc(s.handleReplayDLQ)))
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "postgres unavailable: "+err.Error())
		return
	}
	if err := s.queue.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "redis unavailable: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleDashboardUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/dashboard" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	data, err := web.FS.ReadFile("index.html")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "dashboard unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleDashboardStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GetDashboardStats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load stats")
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleDashboardEvents(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r)
	customerID := r.URL.Query().Get("customer_id")
	events, err := s.store.ListEvents(r.Context(), customerID, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list events")
		return
	}
	if events == nil {
		events = []domain.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleDashboardDeliveries(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r)
	customerID := r.URL.Query().Get("customer_id")
	status := r.URL.Query().Get("status")
	endpointID := r.URL.Query().Get("endpoint_id")
	deliveries, err := s.store.ListDeliveries(r.Context(), customerID, status, endpointID, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list deliveries")
		return
	}
	if deliveries == nil {
		deliveries = []domain.Delivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries})
}

func (s *Server) handleDashboardDeliveryDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	d, attempts, err := s.store.GetDeliveryWithAttempts(r.Context(), "", id)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load delivery")
		return
	}
	if attempts == nil {
		attempts = []domain.DeliveryAttempt{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"delivery": d, "attempts": attempts})
}

func (s *Server) handleDashboardReplayDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	d, err := s.store.ReplayDelivery(r.Context(), "", id)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found or currently in flight")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to replay delivery")
		return
	}
	_ = s.queue.EnqueueEndpoint(r.Context(), d.EndpointID)
	s.metrics.ReplaysTotal.Inc()
	writeJSON(w, http.StatusOK, map[string]any{"delivery": d, "replayed": true})
}

func (s *Server) handleCreateCustomer(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}

	customer, rawKey, err := s.store.CreateCustomer(r.Context(), req.Name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create customer")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"customer": customer,
		"api_key":  rawKey,
	})
}

func (s *Server) handleListCustomers(w http.ResponseWriter, r *http.Request) {
	customers, err := s.store.ListCustomers(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list customers")
		return
	}
	if customers == nil {
		customers = []domain.Customer{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"customers": customers})
}

func (s *Server) handleCreateEndpoint(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	var req struct {
		URL         string   `json:"url"`
		Description string   `json:"description"`
		EventTypes  []string `json:"event_types"`
		MaxRetries  int      `json:"max_retries"`
		TimeoutMS   int      `json:"timeout_ms"`
		Secret      string   `json:"secret"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if !isValidHTTPURL(req.URL) {
		writeError(w, http.StatusBadRequest, "valid http or https url is required")
		return
	}

	ep, err := s.store.CreateEndpoint(r.Context(), postgres.CreateEndpointParams{
		CustomerID:  cust.ID,
		URL:         req.URL,
		Description: req.Description,
		EventTypes:  req.EventTypes,
		MaxRetries:  req.MaxRetries,
		TimeoutMS:   req.TimeoutMS,
		Secret:      req.Secret,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create endpoint")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"endpoint": ep})
}

func (s *Server) handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	endpoints, err := s.store.ListEndpoints(r.Context(), cust.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list endpoints")
		return
	}
	if endpoints == nil {
		endpoints = []domain.Endpoint{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"endpoints": endpoints})
}

func (s *Server) handleGetEndpoint(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	ep, err := s.store.GetEndpoint(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to get endpoint")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"endpoint": ep})
}

func (s *Server) handleUpdateEndpoint(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	var req struct {
		URL         *string   `json:"url"`
		Description *string   `json:"description"`
		EventTypes  *[]string `json:"event_types"`
		IsActive    *bool     `json:"is_active"`
		MaxRetries  *int      `json:"max_retries"`
		TimeoutMS   *int      `json:"timeout_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if req.URL != nil && !isValidHTTPURL(*req.URL) {
		writeError(w, http.StatusBadRequest, "valid http or https url is required")
		return
	}

	params := postgres.UpdateEndpointParams{
		URL:         req.URL,
		Description: req.Description,
		IsActive:    req.IsActive,
		MaxRetries:  req.MaxRetries,
		TimeoutMS:   req.TimeoutMS,
	}
	if req.EventTypes != nil {
		params.HasEventTypes = true
		params.EventTypes = *req.EventTypes
	}

	ep, err := s.store.UpdateEndpoint(r.Context(), cust.ID, r.PathValue("id"), params)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to update endpoint")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"endpoint": ep})
}

func (s *Server) handleDeleteEndpoint(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	err := s.store.DeleteEndpoint(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to delete endpoint")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	var req struct {
		EventType      string          `json:"event_type"`
		Payload        json.RawMessage `json:"payload"`
		IdempotencyKey string          `json:"idempotency_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	req.EventType = strings.TrimSpace(req.EventType)
	if req.EventType == "" {
		writeError(w, http.StatusBadRequest, "event_type is required")
		return
	}
	if len(req.Payload) == 0 || !json.Valid(req.Payload) {
		writeError(w, http.StatusBadRequest, "valid json payload is required")
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = strings.TrimSpace(req.IdempotencyKey)
	}
	var idemPtr *string
	if idemKey != "" {
		idemPtr = &idemKey
	}

	ev, deliveries, deduplicated, err := s.store.IngestEvent(r.Context(), cust.ID, req.EventType, req.Payload, idemPtr)
	if err != nil {
		s.logger.Error("ingest event failed", "customer_id", cust.ID, "error", err)
		writeError(w, http.StatusInternalServerError, "failed to ingest event")
		return
	}

	s.metrics.EventsIngested.WithLabelValues(req.EventType, strconv.FormatBool(deduplicated)).Inc()

	if !deduplicated && len(deliveries) > 0 {
		endpointIDs := make([]string, 0, len(deliveries))
		for _, d := range deliveries {
			endpointIDs = append(endpointIDs, d.EndpointID)
		}
		enqCtx, enqCancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		err := s.queue.EnqueueEndpoints(enqCtx, endpointIDs)
		enqCancel()
		if err != nil {
			// Delivery rows are already safely persisted in Postgres; the worker outbox sweeper
			// will dispatch them automatically if Redis push had a transient failure.
			s.logger.Warn("redis enqueue failed after db commit; sweeper will recover",
				"event_id", ev.ID, "error", err)
		}
	}

	statusCode := http.StatusCreated
	if deduplicated {
		statusCode = http.StatusOK
	}
	if deliveries == nil {
		deliveries = []domain.Delivery{}
	}
	writeJSON(w, statusCode, map[string]any{
		"event":        ev,
		"deliveries":   deliveries,
		"deduplicated": deduplicated,
	})
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	limit, offset := parsePagination(r)
	events, err := s.store.ListEvents(r.Context(), cust.ID, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list events")
		return
	}
	if events == nil {
		events = []domain.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	ev, deliveries, err := s.store.GetEventWithDeliveries(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to get event")
		return
	}
	if deliveries == nil {
		deliveries = []domain.Delivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"event": ev, "deliveries": deliveries})
}

func (s *Server) handleReplayEvent(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	deliveries, err := s.store.ReplayEvent(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "event not found or all deliveries are currently in flight")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to replay event")
		return
	}
	epIDs := make([]string, 0, len(deliveries))
	for _, d := range deliveries {
		epIDs = append(epIDs, d.EndpointID)
	}
	_ = s.queue.EnqueueEndpoints(r.Context(), epIDs)
	s.metrics.ReplaysTotal.Add(float64(len(deliveries)))
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries, "replayed": len(deliveries)})
}

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	limit, offset := parsePagination(r)
	status := r.URL.Query().Get("status")
	endpointID := r.URL.Query().Get("endpoint_id")
	deliveries, err := s.store.ListDeliveries(r.Context(), cust.ID, status, endpointID, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list deliveries")
		return
	}
	if deliveries == nil {
		deliveries = []domain.Delivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries})
}

func (s *Server) handleGetDelivery(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	d, attempts, err := s.store.GetDeliveryWithAttempts(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to get delivery")
		return
	}
	if attempts == nil {
		attempts = []domain.DeliveryAttempt{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"delivery": d, "attempts": attempts})
}

func (s *Server) handleReplayDelivery(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	d, err := s.store.ReplayDelivery(r.Context(), cust.ID, r.PathValue("id"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found or currently in flight")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to replay delivery")
		return
	}
	_ = s.queue.EnqueueEndpoint(r.Context(), d.EndpointID)
	s.metrics.ReplaysTotal.Inc()
	writeJSON(w, http.StatusOK, map[string]any{"delivery": d, "replayed": true})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	limit, offset := parsePagination(r)
	deliveries, err := s.store.ListDeliveries(r.Context(), cust.ID, string(domain.StatusDLQ), "", limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list dlq")
		return
	}
	if deliveries == nil {
		deliveries = []domain.Delivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"dlq": deliveries})
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	cust := customerFromCtx(r.Context())
	deliveries, err := s.store.ReplayDLQ(r.Context(), cust.ID, 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to replay dlq")
		return
	}
	epIDs := make([]string, 0, len(deliveries))
	for _, d := range deliveries {
		epIDs = append(epIDs, d.EndpointID)
	}
	_ = s.queue.EnqueueEndpoints(r.Context(), epIDs)
	s.metrics.ReplaysTotal.Add(float64(len(deliveries)))
	writeJSON(w, http.StatusOK, map[string]any{"replayed": len(deliveries), "deliveries": deliveries})
}

func (s *Server) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := extractKey(r, "X-Admin-Key")
		if key == "" || subtle.ConstantTimeCompare([]byte(key), []byte(s.cfg.AdminAPIKey)) != 1 {
			writeError(w, http.StatusUnauthorized, "invalid or missing admin api key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) requireCustomer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := extractKey(r, "X-API-Key")
		if key == "" {
			writeError(w, http.StatusUnauthorized, "missing customer api key")
			return
		}
		cust, err := s.store.GetCustomerByAPIKey(r.Context(), key)
		if errors.Is(err, postgres.ErrNotFound) {
			writeError(w, http.StatusUnauthorized, "invalid customer api key")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "authentication error")
			return
		}
		ctx := context.WithValue(r.Context(), customerCtxKey, cust)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)
		if r.URL.Path != "/healthz" && r.URL.Path != "/metrics" {
			s.logger.Debug("http request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", rw.status,
				"duration_ms", time.Since(start).Milliseconds(),
			)
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func customerFromCtx(ctx context.Context) *domain.Customer {
	c, _ := ctx.Value(customerCtxKey).(*domain.Customer)
	return c
}

func extractKey(r *http.Request, headerName string) string {
	if v := strings.TrimSpace(r.Header.Get(headerName)); v != "" {
		return v
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func isValidHTTPURL(raw string) bool {
	u, err := url.ParseRequestURI(raw)
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func parsePagination(r *http.Request) (int, int) {
	limit := 50
	offset := 0
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 {
		limit = v
	}
	if v, err := strconv.Atoi(r.URL.Query().Get("offset")); err == nil && v >= 0 {
		offset = v
	}
	return limit, offset
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
