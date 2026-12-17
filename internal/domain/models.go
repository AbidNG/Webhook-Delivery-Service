package domain

import (
	"encoding/json"
	"time"
)

type DeliveryStatus string

const (
	StatusPending   DeliveryStatus = "pending"
	StatusInFlight  DeliveryStatus = "in_flight"
	StatusRetrying  DeliveryStatus = "retrying"
	StatusSucceeded DeliveryStatus = "succeeded"
	StatusDLQ       DeliveryStatus = "dlq"
)

type AttemptOutcome string

const (
	OutcomeSucceeded         AttemptOutcome = "succeeded"
	OutcomeRetryableFailure  AttemptOutcome = "retryable_failure"
	OutcomePermanentFailure  AttemptOutcome = "permanent_failure"
	OutcomeWorkerInterrupted AttemptOutcome = "worker_interrupted"
)

type Customer struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	APIKeyPrefix string    `json:"api_key_prefix"`
	CreatedAt    time.Time `json:"created_at"`
}

type Endpoint struct {
	ID          string    `json:"id"`
	CustomerID  string    `json:"customer_id"`
	URL         string    `json:"url"`
	Description string    `json:"description"`
	Secret      string    `json:"secret,omitempty"`
	EventTypes  []string  `json:"event_types"`
	IsActive    bool      `json:"is_active"`
	MaxRetries  int       `json:"max_retries"`
	TimeoutMS   int       `json:"timeout_ms"`
	NextSeq     int64     `json:"next_seq"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Event struct {
	ID             string          `json:"id"`
	CustomerID     string          `json:"customer_id"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

type Delivery struct {
	ID             string         `json:"id"`
	EventID        string         `json:"event_id"`
	CustomerID     string         `json:"customer_id"`
	EndpointID     string         `json:"endpoint_id"`
	SequenceNum    int64          `json:"sequence_num"`
	Status         DeliveryStatus `json:"status"`
	AttemptCount   int            `json:"attempt_count"`
	MaxRetries     int            `json:"max_retries"`
	NextAttemptAt  time.Time      `json:"next_attempt_at"`
	LockedBy       *string        `json:"locked_by,omitempty"`
	LeaseExpiresAt *time.Time     `json:"lease_expires_at,omitempty"`
	FenceToken     int64          `json:"fence_token"`
	LastError      string         `json:"last_error,omitempty"`
	LastStatusCode *int           `json:"last_status_code,omitempty"`
	CompletedAt    *time.Time     `json:"completed_at,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`

	// Enriched fields for API/dashboard responses
	EventType string          `json:"event_type,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	URL       string          `json:"url,omitempty"`
	Secret    string          `json:"-"`
	TimeoutMS int             `json:"timeout_ms,omitempty"`
}

type DeliveryAttempt struct {
	ID             string            `json:"id"`
	DeliveryID     string            `json:"delivery_id"`
	EventID        string            `json:"event_id"`
	CustomerID     string            `json:"customer_id"`
	EndpointID     string            `json:"endpoint_id"`
	AttemptNumber  int               `json:"attempt_number"`
	WorkerID       string            `json:"worker_id"`
	HTTPStatus     *int              `json:"http_status,omitempty"`
	RequestHeaders map[string]string `json:"request_headers,omitempty"`
	ResponseBody   string            `json:"response_body,omitempty"`
	ErrorMessage   string            `json:"error_message,omitempty"`
	DurationMS     int64             `json:"duration_ms"`
	Outcome        AttemptOutcome    `json:"outcome"`
	StartedAt      time.Time         `json:"started_at"`
	FinishedAt     time.Time         `json:"finished_at"`
}

type DashboardStats struct {
	TotalEvents         int64           `json:"total_events"`
	TotalDeliveries     int64           `json:"total_deliveries"`
	SucceededDeliveries int64           `json:"succeeded_deliveries"`
	FailedDeliveries    int64           `json:"failed_deliveries"`
	PendingDeliveries   int64           `json:"pending_deliveries"`
	RetryingDeliveries  int64           `json:"retrying_deliveries"`
	InFlightDeliveries  int64           `json:"in_flight_deliveries"`
	TotalAttempts       int64           `json:"total_attempts"`
	TotalRetries        int64           `json:"total_retries"`
	AvgLatencyMS        float64         `json:"avg_latency_ms"`
	P50LatencyMS        float64         `json:"p50_latency_ms"`
	P95LatencyMS        float64         `json:"p95_latency_ms"`
	P99LatencyMS        float64         `json:"p99_latency_ms"`
	CustomerStats       []CustomerStats `json:"customer_stats"`
}

type CustomerStats struct {
	CustomerID   string  `json:"customer_id"`
	CustomerName string  `json:"customer_name"`
	TotalEvents  int64   `json:"total_events"`
	Succeeded    int64   `json:"succeeded"`
	FailedDLQ    int64   `json:"failed_dlq"`
	Pending      int64   `json:"pending"`
	Retrying     int64   `json:"retrying"`
	TotalRetries int64   `json:"total_retries"`
	AvgLatencyMS float64 `json:"avg_latency_ms"`
}
