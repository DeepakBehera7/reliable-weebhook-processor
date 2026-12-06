import { Inject, Injectable } from '@nestjs/common';
import { Pool, PoolClient } from 'pg';
import { PG_POOL } from '../db/database.module';
import type { AttemptView, ClaimedEvent, EventStatus, EventView, StatsView } from './events.types';

export interface IngestResult {
  inserted: boolean;
  samePayload: boolean;
  status: EventStatus;
}

export type CompleteSuccessResult = 'completed' | 'lease_lost';
export type CompleteFailureResult =
  | { outcome: 'retry_scheduled'; nextAttemptAt: Date }
  | { outcome: 'failed' }
  | { outcome: 'lease_lost' };
export type ManualRetryResult =
  | { outcome: 'ok'; event: EventView }
  | { outcome: 'not_found' }
  | { outcome: 'not_failed'; status: EventStatus };

/**
 * Every state transition of an event lives here as a single SQL statement or
 * a single transaction. The invariants are enforced by the database, not by
 * in-process locks:
 *
 *  - webhook_events.event_id UNIQUE      -> one event per eventId, first payload wins
 *  - FOR UPDATE SKIP LOCKED + lease      -> one live claim per event
 *  - lease_token fencing on every write  -> a worker that lost its lease cannot change anything
 *  - processed_orders.event_id UNIQUE    -> at most one business row per event, whatever happens
 *  - business row + 'succeeded' in 1 tx  -> a crash can never leave one without the other
 *
 * All times come from the database clock (now()), never from worker clocks.
 */
@Injectable()
export class EventsRepository {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  // ---------------------------------------------------------------- ingestion

  async ingest(eventId: string, type: string, payload: unknown, payloadHash: string): Promise<IngestResult> {
    // ON CONFLICT never touches payload/type: the first delivery wins. We only
    // count redeliveries so the duplicate behaviour is observable.
    // The unique index on event_id serialises concurrent inserts of the same id:
    // exactly one INSERT wins, the rest fall into the DO UPDATE branch.
    // `xmax = 0` is true only for a freshly inserted row (an updated row has a
    // non-zero xmax), which tells us whether this request created the event.
    const { rows } = await this.pool.query<{ inserted: boolean; same_payload: boolean; status: EventStatus }>(
      `INSERT INTO webhook_events (event_id, type, payload, payload_hash)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (event_id) DO UPDATE SET
         delivery_count = webhook_events.delivery_count + 1,
         conflicting_deliveries = webhook_events.conflicting_deliveries
           + CASE WHEN webhook_events.payload_hash <> EXCLUDED.payload_hash THEN 1 ELSE 0 END
       RETURNING (xmax = 0) AS inserted, (payload_hash = $4) AS same_payload, status`,
      [eventId, type, JSON.stringify(payload), payloadHash],
    );
    const row = rows[0];
    return { inserted: row.inserted, samePayload: row.same_payload, status: row.status };
  }

  // ------------------------------------------------------------------ claiming

  /**
   * Atomically claims up to `limit` events for `workerId`:
   *  - pending events whose backoff has elapsed, and
   *  - processing events whose lease expired (their worker is presumed dead).
   *
   * Expired leases on the *last* attempt of a budget are moved to 'failed'
   * instead of being reclaimed: a crash counts as an attempt, otherwise an
   * event that kills its worker every time would be retried forever.
   */
  async claim(workerId: string, limit: number, leaseSeconds: number, maxAttempts: number): Promise<ClaimedEvent[]> {
    return this.tx(async (client) => {
      // 1. Expired leases with no budget left -> permanently failed.
      const dead = await client.query<{ prev_token: string }>(
        `WITH dead AS (
           SELECT id, lease_token AS prev_token
           FROM webhook_events
           WHERE status = 'processing' AND lease_expires_at < now()
             AND attempt_count - budget_start >= $1
           FOR UPDATE SKIP LOCKED  -- rows another worker is touching are left to that worker
         )
         UPDATE webhook_events e SET
           status = 'failed',
           last_error = 'attempt ' || e.attempt_count || ' abandoned: lease expired (worker presumed crashed); retry budget exhausted',
           locked_by = NULL, lease_token = NULL, lease_expires_at = NULL,
           completed_at = now(), updated_at = now()
         FROM dead WHERE e.id = dead.id
         RETURNING dead.prev_token`,
        [maxAttempts],
      );
      await this.closeAbandonedAttempts(client, dead.rows.map((r) => r.prev_token));

      // 2. Claim due work. SKIP LOCKED lets concurrent workers grab disjoint rows
      //    without blocking each other; the CTE row lock + UPDATE make the claim atomic.
      const claimed = await client.query<{
        id: string;
        event_id: string;
        type: string;
        payload: any;
        attempt_count: number;
        budget_start: number;
        lease_token: string;
        prev_token: string | null;
      }>(
        `WITH candidate AS (
           SELECT id, lease_token AS prev_token
           FROM webhook_events
           WHERE (status = 'pending' AND next_attempt_at <= now())
              OR (status = 'processing' AND lease_expires_at < now() AND attempt_count - budget_start < $3)
           ORDER BY next_attempt_at, id  -- oldest due work first (expired leases are naturally old)
           LIMIT $4
           FOR UPDATE SKIP LOCKED
         )
         UPDATE webhook_events e SET
           status = 'processing',
           attempt_count = e.attempt_count + 1,
           locked_by = $1,
           lease_token = gen_random_uuid(),              -- new fencing token: invalidates any previous owner
           lease_expires_at = now() + make_interval(secs => $2),
           updated_at = now()
         FROM candidate c
         WHERE e.id = c.id
         RETURNING e.id, e.event_id, e.type, e.payload, e.attempt_count, e.budget_start, e.lease_token, c.prev_token`,
        [workerId, leaseSeconds, maxAttempts, limit],
      );
      if (claimed.rows.length === 0) return [];

      // 3. Close the attempt rows of any crashed workers we just took over from.
      //    prev_token comes from the CTE, i.e. the value *before* our UPDATE replaced it.
      await this.closeAbandonedAttempts(
        client,
        claimed.rows.map((r) => r.prev_token).filter((t): t is string => t !== null),
      );

      // 4. Open an attempt row for each new claim (same transaction as the claim).
      await client.query(
        `INSERT INTO event_attempts (event_id, attempt_number, worker_id, lease_token)
         SELECT * FROM unnest($1::text[], $2::int[], $3::text[], $4::uuid[])`,
        [
          claimed.rows.map((r) => r.event_id),
          claimed.rows.map((r) => r.attempt_count),
          claimed.rows.map(() => workerId),
          claimed.rows.map((r) => r.lease_token),
        ],
      );

      return claimed.rows.map((r) => ({
        id: r.id,
        eventId: r.event_id,
        type: r.type,
        payload: r.payload,
        attemptNumber: r.attempt_count,
        budgetStart: r.budget_start,
        leaseToken: r.lease_token,
      }));
    });
  }

  private async closeAbandonedAttempts(client: PoolClient, tokens: string[]): Promise<void> {
    if (tokens.length === 0) return;
    await client.query(
      `UPDATE event_attempts
       SET result = 'lease_expired', finished_at = now(),
           error = 'lease expired before the attempt finished (worker crashed or stalled)'
       WHERE lease_token = ANY($1::uuid[]) AND result = 'running'`,
      [tokens],
    );
  }

  /**
   * Extends the lease. Returns false if this worker no longer owns the event
   * (the token changed because another worker reclaimed it), which tells the
   * caller to abort the attempt.
   */
  async heartbeat(id: string, leaseToken: string, leaseSeconds: number): Promise<boolean> {
    const res = await this.pool.query(
      `UPDATE webhook_events
       SET lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
       WHERE id = $1 AND lease_token = $2 AND status = 'processing'`,
      [id, leaseToken, leaseSeconds],
    );
    return res.rowCount === 1;
  }

  // ---------------------------------------------------------------- completion

  /**
   * The business action and the completion are one transaction. If the worker
   * dies anywhere before COMMIT, neither the processed_orders row nor the
   * 'succeeded' status exist, and the event is simply reclaimed later.
   */
  async completeSuccess(claim: ClaimedEvent): Promise<CompleteSuccessResult> {
    return this.tx(async (client) => {
      // Fencing check first: this also row-locks the event, so a reclaimer
      // cannot take it over between here and COMMIT.
      const fenced = await client.query(
        `UPDATE webhook_events SET
           status = 'succeeded', completed_at = now(), updated_at = now(), last_error = NULL,
           locked_by = NULL, lease_token = NULL, lease_expires_at = NULL
         WHERE id = $1 AND lease_token = $2 AND status = 'processing'`,
        [claim.id, claim.leaseToken],
      );
      if (fenced.rowCount !== 1) {
        await client.query('ROLLBACK');
        return 'lease_lost';
      }
      // The business action. ON CONFLICT is a backstop: fencing already makes a
      // second insert impossible, but the UNIQUE constraint guarantees it.
      await client.query(
        `INSERT INTO processed_orders (order_id, event_id)
         VALUES ($1, $2)
         ON CONFLICT (event_id) DO NOTHING`,
        [extractOrderId(claim.payload), claim.eventId],
      );
      await client.query(
        `UPDATE event_attempts SET result = 'succeeded', finished_at = now()
         WHERE lease_token = $1`,
        [claim.leaseToken],
      );
      return 'completed';
    });
  }

  /**
   * Records a failed attempt. Schedules a retry with backoff unless the error is
   * permanent or the current retry budget is used up.
   */
  async completeFailure(
    claim: ClaimedEvent,
    error: string,
    opts: { permanent: boolean; backoffSeconds: number; maxAttempts: number },
  ): Promise<CompleteFailureResult> {
    return this.tx(async (client) => {
      const res = await client.query<{ status: EventStatus; next_attempt_at: Date }>(
        `UPDATE webhook_events SET
           status = CASE WHEN $3::boolean OR attempt_count - budget_start >= $4 THEN 'failed' ELSE 'pending' END,
           next_attempt_at = CASE WHEN $3::boolean OR attempt_count - budget_start >= $4
                                  THEN next_attempt_at ELSE now() + make_interval(secs => $5) END,
           completed_at = CASE WHEN $3::boolean OR attempt_count - budget_start >= $4 THEN now() ELSE NULL END,
           last_error = $6,
           locked_by = NULL, lease_token = NULL, lease_expires_at = NULL,
           updated_at = now()
         WHERE id = $1 AND lease_token = $2 AND status = 'processing'
         RETURNING status, next_attempt_at`,
        [claim.id, claim.leaseToken, opts.permanent, opts.maxAttempts, opts.backoffSeconds, error],
      );
      if (res.rowCount !== 1) {
        await client.query('ROLLBACK');
        return { outcome: 'lease_lost' };
      }
      await client.query(
        `UPDATE event_attempts SET result = 'failed', finished_at = now(), error = $2
         WHERE lease_token = $1`,
        [claim.leaseToken, error],
      );
      const row = res.rows[0];
      return row.status === 'failed'
        ? { outcome: 'failed' }
        : { outcome: 'retry_scheduled', nextAttemptAt: row.next_attempt_at };
    });
  }

  // -------------------------------------------------------------- manual retry

  /**
   * Gives a permanently failed event a fresh retry budget. attempt_count is not
   * reset, so attempt numbers keep increasing across budgets.
   */
  async manualRetry(eventId: string): Promise<ManualRetryResult> {
    // `WHERE status = 'failed'` makes this a compare-and-set: two concurrent
    // retry clicks cannot both succeed, and a pending/processing event is never touched.
    const res = await this.pool.query(
      `UPDATE webhook_events SET
         status = 'pending', budget_start = attempt_count, next_attempt_at = now(),
         completed_at = NULL, updated_at = now()
       WHERE event_id = $1 AND status = 'failed'
       RETURNING event_id`,
      [eventId],
    );
    if (res.rowCount === 1) {
      // Re-read with the attempt history for the response; a worker may already
      // have claimed it in between, which is fine (the view is informational).
      const event = await this.getEvent(eventId);
      return { outcome: 'ok', event: event! };
    }
    // Nothing updated: distinguish "no such event" (404) from "not failed" (409).
    const existing = await this.pool.query<{ status: EventStatus }>(
      'SELECT status FROM webhook_events WHERE event_id = $1',
      [eventId],
    );
    if (existing.rowCount === 0) return { outcome: 'not_found' };
    return { outcome: 'not_failed', status: existing.rows[0].status };
  }

  // -------------------------------------------------------------------- reads

  async listEvents(opts: { status?: EventStatus; limit: number }): Promise<EventView[]> {
    const { rows } = await this.pool.query(
      `${EVENT_VIEW_SQL}
       WHERE ($1::text IS NULL OR e.status = $1)
       ORDER BY e.received_at DESC, e.id DESC
       LIMIT $2`,
      [opts.status ?? null, opts.limit],
    );
    return rows.map(toEventView);
  }

  async getEvent(eventId: string): Promise<EventView | null> {
    const { rows } = await this.pool.query(`${EVENT_VIEW_SQL} WHERE e.event_id = $1`, [eventId]);
    return rows.length ? toEventView(rows[0]) : null;
  }

  /** Raw rows of the business table, so duplicate protection can be checked directly. */
  async processedOrders(eventId?: string): Promise<{ orderId: string | null; eventId: string; processedAt: Date }[]> {
    const { rows } = await this.pool.query(
      `SELECT order_id, event_id, processed_at FROM processed_orders
       WHERE ($1::text IS NULL OR event_id = $1)
       ORDER BY processed_at DESC LIMIT 1000`,
      [eventId ?? null],
    );
    return rows.map((r) => ({ orderId: r.order_id, eventId: r.event_id, processedAt: r.processed_at }));
  }

  async stats(): Promise<StatsView> {
    const { rows } = await this.pool.query(`
      SELECT
        (SELECT coalesce(json_object_agg(status, n), '{}'::json)
           FROM (SELECT status, count(*)::int AS n FROM webhook_events GROUP BY status) s) AS by_status,
        (SELECT count(*)::int FROM webhook_events) AS events,
        (SELECT coalesce(sum(delivery_count), 0)::int FROM webhook_events) AS deliveries,
        (SELECT count(*)::int FROM processed_orders) AS processed_orders,
        (SELECT count(*)::int FROM (SELECT event_id FROM processed_orders GROUP BY event_id HAVING count(*) > 1) d)
          AS events_with_duplicate_orders,
        (SELECT count(*)::int FROM webhook_events WHERE status = 'processing' AND lease_expires_at < now())
          AS expired_leases,
        (SELECT coalesce(json_object_agg(locked_by, n), '{}'::json)
           FROM (SELECT locked_by, count(*)::int AS n FROM webhook_events
                 WHERE status = 'processing' GROUP BY locked_by) w) AS in_flight_by_worker,
        (SELECT count(*)::int FROM event_attempts) AS attempts
    `);
    const r = rows[0];
    // GROUP BY omits statuses with no rows; default them to 0 so the UI always has all four.
    const byStatus = { pending: 0, processing: 0, succeeded: 0, failed: 0, ...r.by_status };
    return {
      events: r.events,
      deliveries: r.deliveries,
      byStatus,
      processedOrders: r.processed_orders,
      eventsWithDuplicateOrders: r.events_with_duplicate_orders,
      expiredLeases: r.expired_leases,
      inFlightByWorker: r.in_flight_by_worker,
      attempts: r.attempts,
    };
  }

  async ping(): Promise<void> {
    await this.pool.query('SELECT 1');
  }

  // ------------------------------------------------------------------ helpers

  /**
   * Runs `fn` inside BEGIN/COMMIT on one dedicated connection. Any thrown error
   * rolls back. The connection always goes back to the pool.
   */
  private async tx<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    let finished = false;
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      // fn may have issued ROLLBACK itself (fencing failures); COMMIT is then a no-op warning.
      await client.query('COMMIT');
      finished = true;
      return result;
    } finally {
      if (!finished) await client.query('ROLLBACK').catch(() => undefined);
      client.release();
    }
  }
}

/**
 * orderId is optional (event schemas are deliberately loose), so a missing one
 * becomes NULL. Non-string values are stored as their JSON text.
 */
export function extractOrderId(payload: any): string | null {
  const orderId = payload?.data?.orderId;
  if (orderId === undefined || orderId === null) return null;
  return typeof orderId === 'string' ? orderId : JSON.stringify(orderId);
}

/**
 * Shared SELECT for the read endpoints: the event, its processed_orders row
 * (at most one, guaranteed by UNIQUE) and its attempts aggregated as JSON in
 * attempt order. LATERAL keeps the aggregation per event, so the outer LIMIT
 * applies to events, not attempt rows.
 */
const EVENT_VIEW_SQL = `
  SELECT e.*,
         po.order_id AS po_order_id, po.processed_at AS po_processed_at,
         coalesce(a.attempts, '[]'::json) AS attempts
  FROM webhook_events e
  LEFT JOIN processed_orders po ON po.event_id = e.event_id
  LEFT JOIN LATERAL (
    SELECT json_agg(json_build_object(
             'attemptNumber', ea.attempt_number,
             'workerId', ea.worker_id,
             'startedAt', ea.started_at,
             'finishedAt', ea.finished_at,
             'result', ea.result,
             'error', ea.error
           ) ORDER BY ea.attempt_number) AS attempts
    FROM event_attempts ea WHERE ea.event_id = e.event_id
  ) a ON true`;

/** Maps a snake_case DB row to the camelCase shape the API returns. */
function toEventView(r: any): EventView {
  return {
    eventId: r.event_id,
    type: r.type,
    status: r.status,
    payload: r.payload,
    attemptCount: r.attempt_count,
    attemptsInCurrentBudget: r.attempt_count - r.budget_start,
    nextAttemptAt: r.status === 'pending' ? r.next_attempt_at : null, // only meaningful while waiting
    lockedBy: r.locked_by,
    leaseExpiresAt: r.lease_expires_at,
    lastError: r.last_error,
    deliveryCount: r.delivery_count,
    conflictingDeliveries: r.conflicting_deliveries,
    receivedAt: r.received_at,
    updatedAt: r.updated_at,
    completedAt: r.completed_at,
    processedOrder: r.po_processed_at ? { orderId: r.po_order_id, processedAt: r.po_processed_at } : null,
    attempts: r.attempts as AttemptView[],
  };
}
