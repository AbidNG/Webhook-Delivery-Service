# REST API Reference

Base URL: `http://localhost:8080`

## Authentication

- **Admin Endpoints** (`/v1/customers`):
  Pass `X-Admin-Key: <ADMIN_API_KEY>` (default dev key: `wh_admin_dev_key`) or `Authorization: Bearer <ADMIN_API_KEY>`.
- **Customer Endpoints** (`/v1/endpoints`, `/v1/events`, `/v1/deliveries`, `/v1/dlq`):
  Pass `X-API-Key: <customer_api_key>` or `Authorization: Bearer <customer_api_key>`.

---

## Health & Observability

- `GET /healthz` — Liveness probe (`200 OK`)
- `GET /readyz` — Readiness probe checking PostgreSQL and Redis connectivity (`200 OK` / `503 Service Unavailable`)
- `GET /metrics` — Prometheus metrics endpoint
- `GET /` or `GET /dashboard` — Built-in Web Monitoring Dashboard

---

## Customers (Admin)

### Create Customer
`POST /v1/customers`

Request:
```json
{
  "name": "Acme Payments"
}
```
Response (`201 Created`):
```json
{
  "customer": {
    "id": "cust_019...",
    "name": "Acme Payments",
    "api_key_prefix": "wh_live_9a2f1c04",
    "created_at": "2026-12-17T12:00:00Z"
  },
  "api_key": "wh_live_9a2f1c04..."
}
```
> Store `api_key` securely; only its SHA-256 hash is persisted.

### List Customers
`GET /v1/customers`

---

## Webhook Endpoints

### Register Endpoint
`POST /v1/endpoints`

Request:
```json
{
  "url": "https://example.com/webhooks",
  "description": "Production payment handler",
  "event_types": ["payment.success", "order.created"],
  "max_retries": 5,
  "timeout_ms": 5000
}
```
Notes:
- Leave `event_types` empty `[]` to subscribe to all event types.
- Omit `secret` to auto-generate an HMAC-SHA256 signing secret (`whsec_...`).

Response (`201 Created`):
```json
{
  "endpoint": {
    "id": "ep_019...",
    "customer_id": "cust_019...",
    "url": "https://example.com/webhooks",
    "description": "Production payment handler",
    "secret": "whsec_...",
    "event_types": ["payment.success", "order.created"],
    "is_active": true,
    "max_retries": 5,
    "timeout_ms": 5000,
    "next_seq": 0
  }
}
```

### List / Get / Update / Delete Endpoints
- `GET /v1/endpoints`
- `GET /v1/endpoints/{id}`
- `PATCH /v1/endpoints/{id}` — partial update (`url`, `description`, `event_types`, `is_active`, `max_retries`, `timeout_ms`)
- `DELETE /v1/endpoints/{id}` (`204 No Content`)

---

## Events & Ingestion

### Publish Event
`POST /v1/events`

Optional Header: `Idempotency-Key: <unique-client-key>` (or `"idempotency_key"` in JSON body).

Request:
```json
{
  "event_type": "payment.success",
  "payload": {
    "payment_id": "pay_12345",
    "amount": 4999,
    "currency": "USD"
  }
}
```

Response:
- `201 Created` when newly accepted (`"deduplicated": false`).
- `200 OK` when deduplicated by `(customer_id, idempotency_key)` (`"deduplicated": true`), returning the original event and deliveries.

### List / Get Events
- `GET /v1/events?limit=50&offset=0`
- `GET /v1/events/{id}` — returns event and all fanned-out delivery records.

### Replay Event
`POST /v1/events/{id}/replay`
Resets non-in-flight deliveries of the event to `pending` with a fresh retry budget while preserving all historical `delivery_attempts`.

---

## Deliveries & Dead Letter Queue (DLQ)

- `GET /v1/deliveries?status=retrying&endpoint_id=...&limit=50&offset=0`
- `GET /v1/deliveries/{id}` — returns delivery metadata and ordered `attempts` array (`attempt_number`, `worker_id`, `http_status`, `duration_ms`, `outcome`, `error_message`, `response_body`).
- `POST /v1/deliveries/{id}/replay` — manually re-enqueue an individual delivery.
- `GET /v1/dlq` — list permanently failed deliveries (`status=dlq`).
- `POST /v1/dlq/replay` — bulk replay up to 100 DLQ deliveries for the customer.

---

## Outbound Webhook Headers & Signature Verification

Every outbound webhook POST includes:
- `X-Webhook-Id`: Unique event ID (`evt_...`)
- `X-Webhook-Delivery-Id`: Unique delivery ID (`del_...`, stable across retries)
- `X-Webhook-Event-Type`: Event type string
- `X-Webhook-Timestamp`: Unix epoch seconds
- `X-Webhook-Signature`: `t=<unix_seconds>,v1=<hex_hmac_sha256>`
- `X-Webhook-Attempt`: 1-based attempt number

HMAC-SHA256 is computed over `"<timestamp>.<raw_json_body>"` using the endpoint's `secret`. Receivers can verify authenticity and reject replay attacks (default 5-minute window) using `pkg/signature.Verify(...)`.
