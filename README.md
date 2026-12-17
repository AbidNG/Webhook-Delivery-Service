# Webhook Delivery Service

A reliable, distributed, at-least-once **Webhook Delivery Platform** built in Go—modeled after production webhook infrastructure like Stripe and GitHub. Applications publish events via a REST API, and horizontally scalable workers deliver signed payloads to customer-configured endpoints with strict per-endpoint ordering, non-blocking exponential backoff retries, Dead Letter Queue (DLQ) management, manual event replay, and crash recovery.

---

## System Architecture

```mermaid
flowchart LR
    Client["Producer App"] -->|"POST /v1/events\n(API Key + Idempotency-Key)"| API["API Server\n(Go net/http)"]
    API -->|"ACID Tx: Event + Fan-out Deliveries\n+ Per-Endpoint sequence_num"| PG[("PostgreSQL\nDurable State & Audit Log")]
    API -->|"XADD endpoint_id"| RS[("Redis Streams\nwebhook:dispatch")]

    subgraph Workers["Distributed Worker Cluster (Horizontally Scalable)"]
        W1["Worker 1\n(Goroutine Pool + Poller + Sweeper)"]
        W2["Worker 2\n(Goroutine Pool + Poller + Sweeper)"]
    end

    RS -->|"XREADGROUP / XAUTOCLAIM"| W1
    RS -->|"XREADGROUP / XAUTOCLAIM"| W2
    W1 <-->|"Per-Endpoint Distributed Lock\n& Retry ZSET"| RZ[("Redis ZSET\nwebhook:retry_zset")]
    W2 <-->|"Per-Endpoint Distributed Lock\n& Retry ZSET"| RZ
    W1 <-->|"Head-of-Line Claim, Lease Renewal\n& Attempt History"| PG
    W2 <-->|"Head-of-Line Claim, Lease Renewal\n& Attempt History"| PG

    W1 -->|"HTTPS POST + HMAC-SHA256"| EP1["Customer Endpoint A"]
    W2 -->|"HTTPS POST + HMAC-SHA256"| EP2["Customer Endpoint B"]

    API -->|"Embedded Web UI"| Dash["Monitoring Dashboard\n(/dashboard)"]
    Prom["Prometheus"] -->|"Scrape /metrics"| API
    Prom -->|"Scrape /metrics"| W1
    Prom -->|"Scrape /metrics"| W2
    Grafana["Grafana"] --> Prom
```

### Key Reliability Flows

#### 1. Per-Endpoint Ordering & Non-Blocking Retries

```mermaid
sequenceDiagram
    participant P as Producer
    participant A as API Server
    participant DB as PostgreSQL
    participant R as Redis (Stream + ZSET)
    participant W as Worker Pool
    participant E as Customer Endpoint

    P->>A: POST /v1/events (Idempotency-Key)
    A->>DB: Tx: Insert event, increment endpoints.next_seq,<br/>insert pending deliveries (seq 1, 2...)
    A->>R: XADD webhook:dispatch {endpoint_id}
    A-->>P: 201 Created

    W->>R: XREADGROUP & SET lock:endpoint:{id} NX PX
    W->>DB: Claim lowest sequence_num WHERE status IN (pending, retrying, in_flight)
    W->>E: POST payload + X-Webhook-Signature (t=...,v1=...)
    alt HTTP 5xx / 429 / Timeout
        E-->>W: 500 Internal Server Error
        W->>DB: Update seq 1 -> retrying (next_attempt_at = now + backoff), log attempt
        W->>R: ZADD webhook:retry_zset (next_attempt_at, endpoint_id)
        Note over W,E: Worker is unblocked immediately for other customers/endpoints!<br/>Seq 2 for this endpoint stays pending until Seq 1 succeeds or enters DLQ.
    else HTTP 2xx
        E-->>W: 200 OK
        W->>DB: Update seq 1 -> succeeded, log attempt, peek seq 2
        W->>R: Release lock & XADD endpoint_id if seq 2 is ready
    end
```

#### 2. Delivery Semantics, Fencing Tokens & Crash Recovery
- **At-Least-Once Delivery**: Events and delivery jobs are committed transactionally in PostgreSQL before queuing to Redis Streams. If a worker crashes after the receiver returns `200 OK` but before committing to PostgreSQL, the job is recovered and redelivered. Receivers should deduplicate using `X-Webhook-Id` / `X-Webhook-Delivery-Id`.
- **Monotonic Fencing Tokens (`fence_token`)**: Every head-of-line claim increments `deliveries.fence_token`. While executing an HTTP call, a background heartbeat renews both the Redis endpoint lock and PostgreSQL lease; if either is lost (e.g., due to a long GC pause or network partition) or another worker reclaims the expired lease, the stale worker aborts its HTTP request immediately and any late DB write is rejected (`ErrFenceLost`).
- **Two-Layer Crash Recovery & Redis Self-Healing**:
  1. **PostgreSQL Lease Expiration**: If a worker dies (`SIGKILL`), its lease expires and the recovery sweeper records a `worker_interrupted` attempt (incrementing `max_retries` by 1 so infrastructure crashes never consume the customer's retry budget) and re-queues the endpoint.
  2. **Redis Stream `XAUTOCLAIM` & `NOGROUP` Auto-Recovery**: Any un-acked message left in a dead worker's Pending Entries List (PEL) is reclaimed via `XAUTOCLAIM` after `CLAIM_IDLE_DURATION`. If Redis restarts empty (`NOGROUP`), workers recreate the consumer group automatically and PostgreSQL's `FindDueEndpoints` outbox sweeper re-dispatches all pending/retrying deliveries.

---

## Technology Choices & Justification

| Component | Technology | Why It Was Chosen |
|---|---|---|
| **Language** | Go (`1.27`) | Lightweight goroutine worker pools, fast HTTP transport, strong `context` cancellation/timeouts, and static single-binary Docker images. |
| **API** | Go `net/http` (1.22+ routing) | Zero-framework bloat, native method/path parameter routing, high throughput, and simple middleware composition. |
| **Database** | PostgreSQL 16 | ACID transactions for idempotent ingestion (`UNIQUE (customer_id, idempotency_key)`), atomic per-endpoint `sequence_num`, `FOR UPDATE SKIP LOCKED` lease recovery, and SQL latency percentile queries. |
| **Queue & Locking** | Redis 7 (Streams + Sorted Sets) | Consumer groups (`XREADGROUP` + `XAUTOCLAIM`) distribute jobs across workers with crash recovery; Redis Sorted Sets (`ZADD` + atomic Lua pop) schedule non-blocking exponential backoff retries; `SET NX PX` provides fast per-endpoint mutual exclusion. |
| **Security** | HMAC-SHA256 (`pkg/signature`) | Constant-time `hmac.Equal` verification over `<timestamp>.<payload>` (`t=...,v1=...`) with configurable replay window tolerance (`5m` default). |
| **Observability** | Built-in Dashboard + Prometheus + Grafana | Real-time web dashboard at `/dashboard` plus Prometheus `/metrics` and pre-provisioned Grafana dashboards. |

---

## Project Structure

```
├── cmd/
│   ├── api/             # REST API server, embedded dashboard, metrics, auto-migrations
│   ├── worker/          # Distributed worker pool, retry poller, crash recovery sweeper
│   ├── mock-receiver/   # Configurable webhook sink (ok, slow, flaky, 500, 429, 400, HMAC verifier)
│   └── loadtest/        # High-concurrency end-to-end load generator
├── internal/
│   ├── api/             # HTTP handlers, API key & admin auth middleware
│   ├── config/          # Environment configuration
│   ├── crypto/          # UUIDv7 IDs, API key hashing, webhook secret generation
│   ├── domain/          # Core models & statuses
│   ├── metrics/         # Prometheus counters, histograms, queue depth gauges
│   ├── queue/redis/     # Redis Streams, Lua retry ZSET, distributed endpoint locks
│   ├── storage/postgres/# Migrations runner, transactional ingestion, head-of-line & recovery SQL
│   └── worker/          # Worker engine, exponential backoff + Retry-After, graceful shutdown
├── pkg/signature/       # Public Go HMAC-SHA256 signing & replay-safe verification helper
├── migrations/          # Embedded PostgreSQL schema migrations
├── monitoring/          # Prometheus config & Grafana provisioned dashboards
├── web/                 # Self-contained Monitoring Dashboard UI
├── tests/integration/   # End-to-end integration & failure-recovery tests
├── docs/API.md          # Complete REST API reference
├── scripts/demo.sh      # Automated live demo covering all DoD scenarios
├── Dockerfile
└── docker-compose.yml
```

---

## Quick Start (Docker Compose)

1. **Start the entire platform** (PostgreSQL, Redis, API, 2 Workers, Mock Receiver, Prometheus, Grafana):
   ```bash
   docker compose up -d --build
   ```
   *(If Docker Desktop CLI is not on your `PATH` on macOS, prefix with `PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH"`.)*

2. **Access the UIs**:
   - **Monitoring Dashboard**: [http://localhost:8080/dashboard](http://localhost:8080/dashboard)
   - **Prometheus**: [http://localhost:9090](http://localhost:9090)
   - **Grafana** (`admin` / `admin`): [http://localhost:3000](http://localhost:3000)

3. **Run the automated end-to-end demo** (multi-customer setup, HMAC verification, strict ordering, idempotency, flaky retries, HTTP 500 -> DLQ, live `docker compose kill worker-1` crash recovery, and manual replay):
   ```bash
   bash ./scripts/demo.sh
   ```

See [docs/API.md](docs/API.md) for full REST API documentation and `curl` examples.

---

## Testing & Verification

### Unit Tests
Covers HMAC-SHA256 signing, replay-window rejection, key generation, exponential backoff + `Retry-After` parsing, and HTTP status classification (`200`, `500`, `429`, `400`, timeouts):
```bash
go test -v ./pkg/... ./internal/...
```

### Integration & Adversarial Failure-Recovery Tests
Runs against real PostgreSQL and Redis instances (`tests/integration/webhook_integration_test.go`), verifying all 11 scenarios:
1. Successful delivery & HMAC-SHA256 verification at the receiver.
2. HTTP 500 retries -> DLQ transition -> manual replay with preserved attempt history.
3. Timeout + HTTP 503 automatic retries leading to eventual delivery.
4. Slow customer isolation (slow endpoint does not block fast customer).
5. Strict per-endpoint ordering across 10 sequential events with multiple workers and an injected mid-sequence failure/retry.
6. Idempotency-key deduplication.
7. Worker crash recovery via expired PostgreSQL lease and Redis Stream `XAUTOCLAIM`.
8. High-concurrency multi-customer burst processing.
9. Ordering & monotonic fencing (`ErrFenceLost`) under lease expiry so stale workers cannot overwrite newer deliveries.
10. Duplicate delivery (`at-least-once`) verification with receiver-side idempotency via `X-Webhook-Delivery-Id`.
11. Complete Redis `FLUSHALL` wipe mid-flight recovering via `NOGROUP` auto-recreation and PostgreSQL `FindDueEndpoints` outbox sweeper.

```bash
make test-integration
```

### Local Docker Benchmark Results
Measured on macOS Docker Desktop (2 workers × 16 goroutines, local `api`, `postgres`, `redis`, `mock-receiver`). These are local Docker benchmark observations rather than production-scale claims:

| Scale | Customers | Concurrency | Ingest Throughput | Ingest Latency (p50 / p95 / p99) | Drain Time | End-to-End Throughput | Delivery Latency (avg / p99) |
|---|---|---|---|---|---|---|---|
| **1,000 events** | 10 | 32 | **1,554.6 /s** (0.64s) | 15.93 / 36.83 / 128.84 ms | 0.86 s | **1,168.9 /s** | 0.09 / 2.00 ms |
| **5,000 events** | 20 | 40 | **2,070.9 /s** (2.41s) | 17.51 / 33.29 / 53.35 ms | 2.85 s | **1,754.7 /s** | 0.13 / 3.00 ms |
| **10,000 events** | 25 | 50 | **2,090.4 /s** (4.78s) | 22.51 / 39.85 / 49.95 ms | 5.52 s | **1,812.9 /s** | 0.19 / 4.00 ms |

All `16,000` benchmark events succeeded with `0` failed ingestions and `0` lost deliveries. Post-benchmark container memory footprint (`docker stats --no-stream`):
- `worker-1` / `worker-2`: `25.49 MiB` / `25.09 MiB`
- `api`: `35.92 MiB`
- `redis`: `17.98 MiB`
- `postgres`: `256.9 MiB`

---

## Security & Production Hardening Checklist
- **Credentials & Secrets**: Copy [`.env.example`](file:///Users/apple/Webhook-Delivery-Service/.env.example) to `.env` and replace `ADMIN_API_KEY` and `GRAFANA_ADMIN_PASSWORD` before deploying beyond localhost. Anonymous Grafana access is disabled by default (`GF_AUTH_ANONYMOUS_ENABLED=false`).
- **Transport & Webhook Verification**: Terminate TLS at a reverse proxy/load balancer in front of `api`, and require HTTPS customer endpoints in production. Customer receivers must verify `X-Webhook-Signature` using `pkg/signature.Verify` (constant-time HMAC-SHA256 + 5-minute replay window).
- **SSRF Consideration**: In production environments where untrusted users supply arbitrary webhook URLs, enable egress filtering or an outbound proxy blocking RFC 1918 / loopback / link-local metadata ranges (`169.254.169.254`).
