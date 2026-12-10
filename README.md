# RelayForge — Reliable Webhook Delivery Service

RelayForge is a backend-focused portfolio project written in Go. It accepts JSON events through an authenticated REST API, queues them on disk, and delivers signed webhooks asynchronously through a bounded worker pool. A minimal embedded HTML/CSS/JavaScript console provides operational visibility. No third-party Go dependencies, database server, or frontend build are required.

## Architecture

```mermaid
flowchart LR
  C[API client / dashboard] --> A[REST API: validation and authentication]
  A --> Q[Persistent queue: atomic snapshots]
  Q --> W[Concurrent worker pool]
  W --> H[HTTP webhook receiver]
  H --> W
  W -->|2xx| D[Delivered]
  W -->|Transient failure| R[Backoff and jitter]
  R --> Q
  W -->|Permanent or exhausted| F[Dead-letter state]
  F -->|Manual replay| Q
  A --> M[Metrics and job inspection]
```

### Features
- Asynchronous dispatch with bounded concurrency and queue capacity.
- Persistent job state, atomic snapshot replacement, startup recovery of interrupted deliveries, and mutex-protected claims.
- Idempotency keys: same target and compact JSON bytes return the existing event; different payload/target returns HTTP 409. JSON object key order is significant.
- Retryable network errors, HTTP 408/425/429 and 5xx; bounded exponential backoff with equal jitter. Other non-2xx responses are dead-lettered without retries. Retry-After is not implemented.
- HMAC-SHA256 webhook signing, timestamp and stable event ID headers, request timeout, no redirect following, configured destination allowlist (no caller-supplied URL).
- Dead-letter inspection and replay; total attempts preserved across replays.
- Bearer-protected API, input size limits, structured JSON logs, metrics, health check, pagination and status filters.
- Graceful shutdown, unit/integration tests, race detector, Dockerfile, GitHub Actions.

## Quick start

Requires Go 1.23 or newer. From the repository root:

```sh
go run ./cmd/relayforge
```

Open http://127.0.0.1:8080 in a browser. The default API token is `dev-token`, for local demonstration only. Use **Dispatch an event** and choose a preset: success, flaky (two simulated 503 responses followed by success), permanent 422, or always-fail 503. Press **New key** for a new event. Reusing the same key and payload demonstrates deduplication. The always-fail example reaches the dead-letter state after five attempts by default. You can inspect and replay dead jobs; replay does not change the payload or destination, so a permanently failing demo will fail again.

### API examples

Bash (on Windows use Git Bash or adapt to PowerShell with `curl.exe`):

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs \
  -H 'Authorization: Bearer dev-token' \
  -H 'Idempotency-Key: order-1001' \
  -H 'Content-Type: application/json' \
  -d '{"target":"receiver","payload":{"event":"order.created","order_id":"1001","mode":"flaky"}}'

curl http://127.0.0.1:8080/api/v1/jobs?status=delivered \
  -H 'Authorization: Bearer dev-token'
curl http://127.0.0.1:8080/api/v1/metrics \
  -H 'Authorization: Bearer dev-token'
```

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/` | Embedded console |
| GET | `/healthz` | Process liveness only |
| POST | `/api/v1/jobs` | Submit (202 new, 200 duplicate, 409 conflict) |
| GET | `/api/v1/jobs?status=&limit=50&offset=0` | Paginated job history (payload omitted) |
| GET | `/api/v1/jobs/{id}` | Inspect event including payload |
| POST | `/api/v1/jobs/{id}/replay` | Requeue dead event |
| GET | `/api/v1/metrics` | State and cumulative attempt counts (JSON) |
| GET | `/api/v1/targets` | Configured target names |
| POST | `/demo/receiver` | Signed local test receiver (demo only) |

### Configuration

| Variable | Default | Purpose |
|---|---|---|
| ADDR | `127.0.0.1:8080` | Listen address |
| DEMO_MODE | `true` | Set `false` to disable demo receiver and require stronger secrets/HTTPS target |
| API_TOKEN | `dev-token` | API bearer token |
| WEBHOOK_SECRET | `dev-secret` | HMAC signing key |
| TARGET_URL | `http://127.0.0.1:8080/demo/receiver` | Destination named `receiver`; update if port changes |
| QUEUE_PATH | `data/queue.json` | Persistent snapshot path |
| QUEUE_CAPACITY | `2000` | Total retained jobs, including completed jobs |
| WORKERS | `4` | Concurrent workers (1–32) |
| MAX_ATTEMPTS | `5` | Attempt limit per run, subject to interrupted-delivery recovery |

For non-demo mode, set unique high-entropy credentials (minimum 24 characters), an HTTPS target under your control, and `DEMO_MODE=false`. Use TLS at a reverse proxy for inbound traffic. Restrict network egress and dashboard/API access; do not expose the demonstration configuration publicly. The dashboard does not persist the token and starts with the local demo token. For real events, replace the sample JSON. Never submit confidential payloads to the demo.

### Signing contract

`X-Webhook-Signature: sha256=<hex HMAC-SHA256(secret, timestamp + "." + exact request body)>`

A receiver should validate timestamp freshness and compare signatures in constant time. It should deduplicate using `X-Webhook-ID` in durable storage. `X-Webhook-Attempt` is a cumulative informational count and is not included in the signature. The demo checks signatures and timestamps but is not a durable deduplicating receiver.

## Reliability semantics and trade-offs

Delivery is **at least once under normal recovery assumptions**, not exactly once. A crash after a remote receiver processes an event but before the local result is persisted may cause duplicate delivery. Permanent failures or exhausted retries stop automated delivery. A restart may consume additional attempts while recovering an interrupted delivery. A receiver must be idempotent.

This is a single-process reference implementation. Do not run multiple processes against the same queue file. Each state mutation rewrites the entire snapshot with file fsync and atomic rename (directory sync is best effort). There is no retention job; when the cap is reached, new jobs receive HTTP 503 until an operator migrates/archives the data offline. A process restart recovers running jobs; there is no distributed lease expiration. This favors reproducibility without dependencies over throughput and is not a production-grade distributed broker. Payloads are stored unencrypted on disk; no tenant isolation or RBAC is provided. Configured destinations are trusted operator input, not a full SSRF protection system. No performance benchmark or high-throughput claim is made.

### Next steps for production

Replace the snapshot store with PostgreSQL transactions and `FOR UPDATE SKIP LOCKED`, add expiring leases and retention, separate API and workers, add tenant-scoped idempotency and rate limiting, instrument Prometheus/OpenTelemetry, use managed secrets and add load testing and a transactional outbox. Redis or a message broker can be considered if requirements justify them.

## Test and build

```sh
go test -race ./...
go vet ./...
go build -o relayforge ./cmd/relayforge
```

On Windows use `-o relayforge.exe`. CI runs these checks on GitHub Actions. Tests cover concurrent claims, duplicate requests, persistence failures, recovery, replay, backoff, signed deliveries, retries, redirect prevention, and HTTP API validation. Docker is optional:

```sh
docker compose up --build
```

Compose binds the published port to loopback and persists data in a named volume. Docker execution has not been verified in the development environment.

## Repository structure

```
cmd/relayforge/          application bootstrap and configuration
internal/queue/          job state machine and persistent storage
internal/delivery/       workers, retry policies, HTTP signing
internal/httpapi/        REST handlers and embedded dashboard
.github/workflows/       continuous integration
Dockerfile               reproducible container build
compose.yaml             local container demo
```

## Portfolio summary

A reliability-oriented Go webhook service with asynchronous workers, persistent queues, idempotent ingestion, signed HTTP delivery, exponential backoff, dead-letter replay and a minimal operations dashboard. The repository demonstrates backend concurrency, failure handling, REST API design, persistence trade-offs and automated testing.
