# Reliable Webhook Processor

NestJS API and NestJS background workers on PostgreSQL, plus a Next.js operations page.
Webhooks are persisted before they are acknowledged. Workers coordinate only through
Postgres row locks, leases and fencing tokens. Each successful event writes exactly one
`processed_orders` row, even with simultaneous duplicate deliveries, retries and
`docker kill`.

```
docker compose up --build
```

| What | Where |
|---|---|
| API | http://localhost:4000 (`POST /webhooks`) |
| Operations page | http://localhost:3000 |
| Postgres | `localhost:5433` (user/password `postgres`, database `webhooks`) |
| Workers | containers `webhook-worker-1`, `webhook-worker-2` |

No other setup is needed. A one-shot `migrate` service creates the schema before the API and workers start.

---

## Demo scenarios

The demo script has no dependencies. Run it from the repo root while the stack is up.
Node 22.18 or later runs `.ts` files directly; with older Node, use `npx tsx scripts/demo.ts …`.

```bash
node scripts/demo.ts duplicate     # 30 simultaneous deliveries (5 with a different payload) + late redeliveries -> 1 row
node scripts/demo.ts temporary     # fail_then_succeed:2 -> fails twice, succeeds on attempt 3
node scripts/demo.ts permanent     # always_fail -> stops after MAX_ATTEMPTS, marked failed
node scripts/demo.ts manual-retry  # fail_then_succeed:7 -> fails at cap, manual retry -> attempts 6,7 fail, 8 succeeds
node scripts/demo.ts parallel      # 8 x slow:5 -> ~5s wall time, both workers busy, timeline printed
node scripts/demo.ts crash         # slow:20, runs `docker kill` on whichever worker holds it, other worker recovers
node scripts/demo.ts burst         # 500 events at once (mixed simulate values), all reach a terminal state
node scripts/demo.ts all
```

Each scenario prints the attempt history and PASS/FAIL checks. To kill the worker yourself,
run `node scripts/demo.ts crash --no-kill`. It tells you which container to kill. Afterwards,
bring the worker back with `docker compose up -d worker-1` (or `worker-2`).

To send an event by hand:

```bash
curl -i -X POST localhost:4000/webhooks -H 'content-type: application/json' \
  -d '{"eventId":"evt_123","type":"order.created","data":{"orderId":"ORD-1001","customerId":"CUS-42","simulate":"fail_then_succeed:2"}}'
```

To inspect the database directly:

```bash
docker compose exec postgres psql -U postgres -d webhooks -c \
  "SELECT event_id, count(*) FROM processed_orders GROUP BY event_id HAVING count(*) > 1"   # always 0 rows
```

| Endpoint | Purpose |
|---|---|
| `POST /webhooks` | Ingest. Returns `202` for new and duplicate deliveries, `400` for a malformed envelope |
| `GET /events?status=&limit=` | Events with their attempt history |
| `GET /events/:eventId` | One event, its attempts, and its `processed_orders` row |
| `POST /events/:eventId/retry` | Manual retry of a `failed` event (`409` if the event is not failed) |
| `GET /processed-orders?eventId=` | Raw rows of the business table |
| `GET /stats`, `GET /health` | Counts by status, in-flight work per worker, expired leases |

---

## Architecture

```
            POST /webhooks
                  │  INSERT … ON CONFLICT (event_id) DO UPDATE delivery_count+1   (payload never overwritten)
                  ▼  202 only after the INSERT has committed
   ┌─────────────────────────────── webhook_events (the queue) ───────────────────────────────┐
   │ pending ──claim──► processing ──success (1 tx with processed_orders insert)──► succeeded │
   │    ▲                   │  └──failure, budget left──► pending (next_attempt_at = backoff) │
   │    │                   │  └──failure, budget used / permanent error──► failed           │
   │    └──lease expired────┘        (another worker reclaims)           failed ──manual retry──► pending
   └──────────────────────────────────────────────────────────────────────────────────────────┘
        ▲ claim: UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED)
   worker-1 (10 slots)    worker-2 (10 slots)        each attempt → event_attempts row
```

**Persisting the event is enqueueing it.** The `webhook_events` table is both the record of
what was received and the job queue. There is no second system that could disagree with it.

**Claiming.** Each worker runs `WORKER_CONCURRENCY` slot loops. A slot claims one due event in
a single transaction:
- It selects due events: `pending` events whose `next_attempt_at` has passed, or `processing`
  events whose lease has expired.
- It locks the selected rows with `FOR UPDATE SKIP LOCKED`. Concurrent claimers skip each
  other's rows instead of blocking, so no event goes to two claimers.
- It sets `status='processing'`, increments `attempt_count`, writes a new random `lease_token`,
  and sets `lease_expires_at = now() + LEASE_SECONDS`.
- In the same transaction, it inserts an `event_attempts` row and closes any attempt
  abandoned by a crashed worker as `lease_expired`.

**Executing.** The simulated work runs outside any transaction. Every `HEARTBEAT_SECONDS`
the worker extends its lease with `UPDATE … WHERE lease_token = mine`. The attempt is aborted
if either of these happens:
- The heartbeat matches no row, because someone else now owns the event.
- The worker cannot confirm its lease before its own conservative estimate of when the lease
  expires, for example because the database is unreachable.

**Completing.** One transaction does all of the following:
1. Runs `UPDATE webhook_events SET status='succeeded' … WHERE id=$1 AND lease_token=$mine`.
   This is the fencing check, and it also row-locks the event.
2. Runs `INSERT INTO processed_orders … ON CONFLICT (event_id) DO NOTHING`.
3. Closes the attempt row.

If the fencing check matches no row, the transaction rolls back: a worker that lost its lease
cannot write anything. Failures follow the same fenced path and schedule a retry with
exponential backoff plus jitter, or mark the event `failed`.

**Time.** All timestamps (leases, backoff, attempt times) use Postgres `now()`, so clock skew
between containers doesn't matter.

### Data model

| Table | Key constraints | Notes |
|---|---|---|
| `webhook_events` | `event_id UNIQUE`; `CHECK` that a lease exists exactly when `status='processing'` | `attempt_count` never resets; `budget_start` marks where the current retry budget began; also holds `delivery_count`, `conflicting_deliveries` and the payload hash |
| `processed_orders` | `event_id UNIQUE REFERENCES webhook_events` | The business record; only ever written inside the completion transaction |
| `event_attempts` | `UNIQUE(event_id, attempt_number)`, `lease_token UNIQUE` | Event, attempt number, worker, start and finish times, result (`running`/`succeeded`/`failed`/`lease_expired`), error |

Partial indexes cover the two claim paths: due `pending` events and expiring `processing` leases.

---

## Libraries

| Library | Why |
|---|---|
| **NestJS 11** (API + standalone worker app context) | Required by the brief. One codebase with two entrypoints (`main.ts`, `worker.ts`), sharing the repository and config |
| **pg** (node-postgres), hand-written SQL, no ORM | Correctness here depends on exact locking semantics: `FOR UPDATE SKIP LOCKED`, `ON CONFLICT`, fenced `UPDATE … RETURNING`, transaction boundaries. An ORM would hide exactly the parts reviewers need to see. All SQL is in [events.repository.ts](backend/src/events/events.repository.ts) |
| No Redis or BullMQ (Postgres as the queue) | The completion and the business row must commit atomically. With a separate queue that becomes a dual-write problem, needing an outbox and reconciliation. At this scale Postgres handles the load easily |
| **class-validator** | Validates the webhook envelope (`eventId`, `type`, `data`) using Nest's standard `ValidationPipe` |
| **Jest + ts-jest + supertest** | Test runner and HTTP-level tests |
| **embedded-postgres** (dev only) | Starts a real PostgreSQL for tests without needing Docker. Concurrency guarantees can't be tested against a mock |
| **Next.js 16** (App Router, one client page) | Required by the brief. Polls the API every 2 seconds; no UI library, since styling isn't graded |

Migrations are SQL strings run by a tiny runner, serialized with a Postgres advisory lock
([migrate.ts](backend/src/db/migrate.ts)). Two tables didn't justify a migration framework.

---

## Correctness guarantees

| Guarantee | Why it holds |
|---|---|
| An acknowledged event is never lost | `202` is returned only after the `INSERT` commits. If the database is down, the sender gets a `5xx` and redelivers |
| One event per `eventId`; the first payload wins | `UNIQUE(event_id)` + `ON CONFLICT`. The conflict branch only increments counters and never touches `payload`. Concurrent deliveries are serialized by the unique index, so exactly one request inserts (tested with 50 simultaneous requests) |
| At most one `processed_orders` row per event | Fencing makes a second insert impossible in practice, and `UNIQUE(event_id)` makes it impossible in any case |
| No `processed_orders` row without `succeeded`, and no `succeeded` without the row | Both are written in one transaction. A crash before `COMMIT` rolls back both, and the event is reclaimed later (tested by cutting the DB connection mid-transaction) |
| Two workers never claim the same event at the same time | `FOR UPDATE SKIP LOCKED` within one claim. A lease can only be taken over after it expires (tested with 20 simultaneous claimers) |
| A worker that lost its lease can't commit or record anything | Every write is conditioned on `lease_token = mine`, and every claim generates a new token (tested with a stalled "zombie" worker) |
| Slow events (`slow:N` longer than the lease) aren't reclaimed while their worker is alive | Heartbeats extend the lease (tested with `slow:2` against a 0.5s lease and a rival worker polling) |
| A crashed worker's event is recovered | An expired lease makes the event claimable again. The crashed attempt is recorded as `lease_expired` |
| Retries stop | `attempt_count - budget_start >= MAX_ATTEMPTS` leads to `failed`. A crash on the last attempt also leads to `failed`, so an event that keeps killing its worker can't loop forever |
| Manual retry gives a fresh budget; attempt numbers keep increasing | Retry sets `budget_start = attempt_count` and never resets `attempt_count` |
| `simulate` contract | `fail_then_succeed:N` compares N with the global attempt number, so any N works, including N above the cap (it needs manual retries). `slow:N` accepts any N, including decimals and values longer than the lease, thanks to heartbeats; sleeps beyond Node's timer limit are chunked |

### Tests

There are 17 tests, all against a real PostgreSQL ([backend/test](backend/test)):

- **ingestion.spec.ts**: 50 simultaneous deliveries with different payloads produce 1 row, 50 × `202`, exactly one `duplicate:false`, and the winning payload is stored. Later conflicting deliveries are ignored. Redelivery after processing doesn't write a second row.
- **concurrency.spec.ts**: 20 claimers racing for 60 events claim each event once. 4 workers × 5 slots process 200 mixed events with exactly 200 `processed_orders` rows, no overlapping attempts on any event, and contiguous attempt numbers.
- **crash-recovery.spec.ts**: recovery after a worker dies; a crash between the business insert and `COMMIT` (connection cut); fencing of a stalled worker; heartbeat keeping a slow event; a crash on the final attempt.
- **retries.spec.ts**: `fail_then_succeed:2`; `always_fail` stopping; backoff respected; N above the cap followed by a manual retry; an invalid `simulate` value; parser and backoff unit tests.

```bash
cd backend && npm ci && npm test        # starts a throwaway Postgres via embedded-postgres (no Docker needed)

# or against the compose Postgres (uses a separate database, because the tests TRUNCATE tables):
docker compose exec postgres createdb -U postgres webhooks_test
TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5433/webhooks_test npm test
```

---

## Known limitations

1. **Only `processed_orders` is exactly-once. The work itself runs at least once.** If a worker crashes after doing a real external side effect (for example, calling a payment API) but before `COMMIT`, the retry repeats the side effect. Here the "side effect" is a simulated sleep, so nothing is harmed. A real integration would need to pass the `eventId` downstream as an idempotency key.
2. **A stalled worker can still be executing while another worker runs the same event.** Suppose a worker is alive but stalls for longer than `LEASE_SECONDS`: a long GC or event-loop pause, or a network partition from Postgres. Another worker can then reclaim the event and start it. The stalled worker stops at its next heartbeat tick, or when its local lease deadline passes. Its commit is always rejected by fencing. So "never process concurrently" holds for *commits* unconditionally, but for *execution* only while heartbeats get through. The local deadline uses `Date.now()`, so a large backwards jump of the wall clock on the worker host would widen this window.
3. **Recovery after a crash takes up to `LEASE_SECONDS`** (15s in compose) plus one poll interval. A shorter lease recovers faster but makes limitation 2 more likely under load.
4. **A crashed attempt counts toward the retry budget.** An event whose worker is killed `MAX_ATTEMPTS` times in a row ends up `failed`, even if the event itself is healthy. It can be manually retried.
5. **Graceful shutdown aborts slow work.** On `SIGTERM`, a worker stops claiming and waits `SHUTDOWN_GRACE_MS` (5s). Then it aborts in-flight attempts and records them as retryable failures, which consume an attempt. A `slow:N` event longer than the grace period can't finish during a `docker stop`.
6. **Polling.** 2 workers × 10 slots poll every ~250ms (with jitter) when idle, which is roughly 80 small queries per second. That adds up to about 250ms of pickup latency. `LISTEN/NOTIFY` would remove both.
7. **Duplicate deliveries take a row lock.** Duplicates increment `delivery_count`, so a duplicate that arrives during a worker's completion transaction waits for it (milliseconds). A flood of duplicates for one hot `eventId` is serialized on that row. `DO NOTHING` would avoid this, at the cost of the counters.
8. **The claim query uses an `OR` across two partial indexes**, and terminal events are never archived. At millions of rows the planner may scan, and the table grows without bound. This needs retention or partitioning.
9. **No ordering guarantees.** Two events for the same `orderId` can be processed concurrently or out of order. Deduplication is by `eventId` only, so two different eventIds for the same order produce two `processed_orders` rows, which matches the brief's definition of identity.
10. **No authentication**: webhook signature verification, rate limiting and auth on the retry endpoint are out of scope. Request bodies over Express's default 100 KB are rejected with `413`.
11. **The operations page shows only the latest 300 events**, with no pagination or search.

---

## Decisions (where the brief left things open)

- **Postgres-backed queue instead of Redis**, for atomic completion (see Libraries).
- **Malformed envelopes get `400`, not `202`.** A request without a string `eventId`/`type` or an object `data` can't be deduplicated or processed, so accepting it would be dishonest. Anything with a valid envelope gets `202`.
- **Conflicting redeliveries** (same `eventId`, different payload) get `202`, are ignored, and are counted in `conflicting_deliveries`. They are logged and shown on the page. Payloads are compared by SHA-256 of canonical JSON, so key order doesn't matter.
- **`data.orderId` is optional.** `processed_orders.order_id` is nullable rather than rejecting the event; "complicated event schemas" are out of scope.
- **Unknown or invalid `simulate` values fail permanently after 1 attempt.** Retrying cannot fix them. Values are trimmed and matched case-insensitively. `fail_then_succeed:0` and `slow:0` succeed immediately.
- **Attempt numbers are global.** `fail_then_succeed:N` counts every attempt, including crashed (`lease_expired`) ones and attempts from earlier budgets.
- **A crash counts as an attempt** (see limitation 4), to prevent infinite crash loops.
- **Backoff:** `min(BACKOFF_MAX, BACKOFF_BASE × 2^(n-1))` with equal jitter (50–100% of that value). n is the attempt number within the current budget, so a manual retry starts fast again.
- **Compose defaults:** `MAX_ATTEMPTS=5`, `LEASE_SECONDS=15`, `HEARTBEAT_SECONDS=5`, `BACKOFF_BASE_SECONDS=1`, `BACKOFF_MAX_SECONDS=30`, `WORKER_CONCURRENCY=10`. The lease is short enough that the crash demo recovers in about 15s, with three heartbeats per lease for safety. All of these can be overridden through the environment, for example `MAX_ATTEMPTS=3 docker compose up`. The code defaults are 30s lease and 2s backoff base.
- **Two named worker services instead of `replicas: 2`**, with fixed container names, so `docker kill webhook-worker-1` works as written. They have no restart policy, so after a kill the recovery is visibly done by the *other* worker.
- **Worker identity** is `<WORKER_NAME>/<random>` and changes on every process start, so a restarted container is distinguishable from the instance that crashed.
- **Manual retry only applies to `failed` events.** Retrying a pending or processing event would race the workers.

---

## What I'd do next (in priority order)

1. **Idempotency keys for real downstream calls** (limitation 1). This is the only gap that could cause real-world double effects, so it comes first. The `eventId` (or `eventId` plus attempt number) would be sent as the idempotency key, with an outbox for any side effects that must happen together with the completion.
2. **Observability:** queue depth, age of the oldest pending event, attempt outcome rates, lease expiries, and alerts on `failed`. In production, these are how you learn that limitations 2–4 are actually happening.
3. **`LISTEN/NOTIFY` wake-ups** (limitation 6). They cut pickup latency and idle load, and polling stays as the fallback.
4. **Retention and partitioning** of terminal events and attempts (limitation 8). This only matters once volume grows, which is why it's lower on the list.
5. **An end-to-end chaos test in CI** that runs this compose file and drives `docker kill` and `docker stop` through Testcontainers. Today, crash recovery is covered by deterministic in-process tests plus the demo script.
6. **Signature verification (HMAC) and rate limiting** on `POST /webhooks`, plus auth on the operations endpoints.
