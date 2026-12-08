# TicketRush 🎟️

![.NET](https://img.shields.io/badge/.NET-8.0-512BD4) ![SQL Server](https://img.shields.io/badge/SQL%20Server-2022-CC2927) ![Redis](https://img.shields.io/badge/Redis-7.4-DC382D) ![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3.13-FF6600) ![License](https://img.shields.io/badge/license-MIT-green)

A **.NET 8 learning project** that shows how **Redis, RabbitMQ and SQL Server** work together to survive a traffic surge: a concert ticket drop where **hundreds of thousands of fans press "Book" at the same moment**.

- **Read path:** show details and live seat counts come from **Redis**. On a miss, or if Redis is down, they come from **SQL Server**.
- **Write path:** every booking is put on a **RabbitMQ** queue and the fan gets `202 Accepted` + a status URL in milliseconds. **Workers** drain the queue in batches and allocate seats **first come, first served**, without ever overselling.
- **Cache freshness:** Redis TTL is **at most 10 minutes**, but any change (seats booked, seats added) is **pushed into Redis immediately**. Unchanged data simply stays cached.

---

## Architecture

```mermaid
flowchart LR
    Fans((1,000,000 fans)) -->|GET /shows/id| API
    Fans -->|POST /reservations| API

    subgraph API [TicketRush.Api]
        RL[Rate limiter<br/>429] --> V[Validate + cheap checks<br/>sold out? → 409]
        V --> BUF[Bounded buffer<br/>full → 503]
        BUF -->|batch of 500<br/>1 confirm| PUB[Publisher confirms]
    end

    API <-->|cache-aside<br/>+ write-through| R[(Redis<br/>shows · statuses · idempotency)]
    API -.->|miss / Redis down| SQL[(SQL Server)]
    PUB --> Q[[rush.reservations]]
    Q -->|prefetch 1000| W1[Worker 1]
    Q --> W2[Worker 2]
    Q --> W3[Worker N]
    W1 -->|1 transaction per batch<br/>UPDLOCK + bulk copy| SQL
    W1 -->|new seat count<br/>+ statuses| R
    W1 -.->|failed| RQ[[retry queue<br/>TTL 5s]] -.-> Q
    W1 -.->|poison / max retries| DLQ[[dead-letter queue]]
```

### Booking flow

```mermaid
sequenceDiagram
    participant F as Fan
    participant A as API
    participant R as Redis
    participant Q as RabbitMQ
    participant W as Worker
    participant S as SQL Server

    F->>A: POST /api/shows/1/reservations (Idempotency-Key)
    A->>R: show cached? sold out? key used before?
    A->>Q: publish (grouped with ~500 other requests, one confirm)
    A-->>F: 202 Accepted {requestId, statusUrl}
    W->>Q: consume batch (up to 500 / 200 ms)
    W->>S: BEGIN · UPDLOCK shows · allocate · INSERT · UPDATE seats · COMMIT
    W->>R: push new seat count (versioned) + statuses
    W->>Q: ack whole batch
    F->>A: GET /api/reservations/{id}
    A->>R: status (fallback: SQL Server)
    A-->>F: Confirmed / Rejected(SoldOut, FanLimitExceeded, ...)
```

---

## What You Can Learn Here

| Topic | Where | Idea |
| :--- | :--- | :--- |
| Cache-aside + fallback | `Core/Caching/ShowCache.cs` | Redis first, SQL on miss **or outage** |
| Write-through with versions | `ShowCache.RefreshAsync`, `RedisCacheStore` | After a commit the new row is pushed to Redis; a Lua compare-and-set on SQL `rowversion` stops stale data from overwriting fresh data |
| Cache stampede protection | `ShowCache.LoadOnceAsync` | 1,000 concurrent misses → **1** SQL query |
| Circuit breaker | `Core/Caching/CircuitBreaker.cs` | Stop waiting for Redis timeouts while it is down |
| Group commit to RabbitMQ | `Core/Messaging/IngestionBuffer.cs` | 500 requests share one publisher-confirm round-trip |
| Back-pressure & load shedding | `IngestionBuffer`, `QueueDepthMonitor` | Full buffer or deep queue → instant `503 + Retry-After` |
| Batch consumer | `Worker/ReservationConsumer.cs` | Prefetch, size/time window, one multiple-ack per batch |
| Set-based SQL | `Core/Data/SqlReservationRepository.cs` | `SqlBulkCopy` → temp table → one transaction, `UPDLOCK` |
| Pure business rules | `Core/Domain/TicketAllocator.cs` | FCFS, all-or-nothing, per-fan limit: unit tested without a DB |
| Retries & DLQ | `RabbitTopology`, `ReservationBatchProcessor` | Failed batch → split → retry with TTL → dead-letter after 3 |
| Idempotency | `Idempotency-Key` header + `UNIQUE(RequestId)` | Client retries and broker redeliveries never book twice |

---

## Business Rules

1. **First come, first served:** by the time the API received the request.
2. **All or nothing:** you get every seat you asked for, or none.
3. A request that doesn't fit is rejected (`NotEnoughSeats`), but a smaller one after it can still succeed.
4. **Anti-scalping:** at most `MaxSeatsPerFan` per fan per show (case-insensitive fan ids).
5. **Never oversell:** enforced in C#, under `UPDLOCK`, and by a `CHECK (AvailableSeats >= 0)` constraint.

Demo data (fictional artists): show **4** has only 100 seats (sells out fast), show **5** has already started.

---

## Run It

```bash
cp .env.example .env                              # put strong values in every field
docker compose up -d --build --scale worker=3     # SQL Server, Redis, RabbitMQ, API, 3 workers
```

| URL | What |
| :--- | :--- |
| `http://localhost:8080/api/shows/1` | Show details (`X-Data-Source: Cache/Database` header) |
| `http://localhost:8080/health/ready` | SQL / Redis / RabbitMQ health |
| `http://localhost:15672` | RabbitMQ management UI (watch the queue fill & drain) |

Try the requests in [`TicketRush.http`](TicketRush.http) (VS Code REST Client, Visual Studio or Rider).

### API

| Method | Route | Auth | Result |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/shows/{id}` | – | `200` show · `404` |
| `POST` | `/api/shows/{id}/reservations` | `X-Api-Key` | `202` queued · `400` invalid · `409` sold out / started · `429` rate limited · `503` overloaded |
| `GET` | `/api/reservations/{requestId}` | `X-Api-Key` | `200` Queued / Confirmed / Rejected / Failed · `404` |
| `POST` | `/api/admin/shows/{id}/seats` | admin `X-Api-Key` | `200` updated show (Redis refreshed at once) |

### Load test: one million requests

```bash
# ~1,000,000 requests: 10,000 per second for 100 seconds
k6 run -e API_KEY=<your key> -e RATE=10000 -e DURATION=100s load-tests/flash-sale.js
```

Watch RabbitMQ absorb the spike while the workers drain it at the database's pace. `503`/`429` responses are **correct, fast** answers telling clients to back off. Tune `Ingestion__*`, `Worker__*` and `Security__RequestsPerSecondPerClient` in `docker-compose.yml`.

### Development

```bash
dotnet build
dotnet test          # 30 tests: allocator, cache fallback, stampede, versioning, batching, retries, DLQ
```

---

## Failure Scenarios

| Failure | What happens |
| :--- | :--- |
| Redis down | Reads fall back to SQL (breaker skips Redis for 30 s); bookings with an `Idempotency-Key` get `503` (dedupe can't be guaranteed); workers keep committing |
| RabbitMQ down | API returns `503`, nothing is half-accepted |
| Worker crashes mid-batch | Un-acked messages are redelivered; `UNIQUE(RequestId)` makes it harmless |
| One bad message in a batch | Batch is split; only the bad one is retried, then dead-lettered |
| Deadlock / timeout | Retried via the retry queue (5 s TTL), max 3 times |
| Queue too deep | Load shedding: `503 + Retry-After` until workers catch up |

---

## Security

| Concern | Mitigation |
| :--- | :--- |
| Unauthorised access | `X-Api-Key` (separate client and admin keys), SHA-256 + constant-time compare, **fails closed** when no keys are configured |
| Abuse / DoS | Per-client rate limiting, 8 KB body limit, bounded buffers, load shedding |
| SQL injection | Parameterised commands only; the DB name is validated **and** `QUOTENAME`d |
| Double booking / replay | Idempotency keys (atomic `SET NX`), `UNIQUE(RequestId)`, `CHECK` constraints |
| Scalping via letter case | Fan ids normalised; allocator compares case-insensitively |
| Poison messages | Validated twice (API + worker), tampered retry headers are distrusted, bounded retries, DLQ |
| Information leaks | RFC 7807 problem details, no stack traces, no fan ids in logs, `nosniff`, `no-store` on status |
| Secrets | Only from environment / `.env` (git-ignored); Compose refuses to start without them |
| Infrastructure | Ports bound to `127.0.0.1`, Redis password + dangerous commands disabled, containers run as non-root |
| Dependencies | CI fails on known-vulnerable NuGet packages |

> For production: use a least-privilege SQL login instead of `sa`, TLS for Redis (`ssl=true`) and RabbitMQ (`amqps://`), and a secret store (Key Vault) instead of `.env`.

---

## Project Structure

```text
src/
├── TicketRush.Core/     domain rules, Redis cache, SQL repositories, RabbitMQ publishing, batch processor
├── TicketRush.Api/      minimal API: endpoints, API keys, rate limiting
└── TicketRush.Worker/   batch consumer (scale with --scale worker=N)
sql/001_schema.sql       idempotent schema + demo shows
tests/                   xUnit tests with in-memory fakes
load-tests/              k6 flash-sale script
```

## License
MIT
