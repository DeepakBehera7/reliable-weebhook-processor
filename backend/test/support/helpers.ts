import { Pool } from 'pg';
import type { ProcessorConfig } from '../../src/config';
import { migrate } from '../../src/db/migrate';
import { EventsRepository } from '../../src/events/events.repository';
import type { EventStatus, EventView } from '../../src/events/events.types';
import { payloadHash } from '../../src/events/payload-hash';
import { EventProcessor, ProcessorLogger } from '../../src/processing/event-processor';

export async function createTestPool(): Promise<Pool> {
  const url = process.env.TEST_DATABASE_URL;
  if (!url) throw new Error('TEST_DATABASE_URL not set (global setup failed?)');
  const pool = new Pool({ connectionString: url, max: 40 });
  await migrate(pool);
  return pool;
}

export async function resetDb(pool: Pool): Promise<void> {
  await pool.query('TRUNCATE event_attempts, processed_orders, webhook_events RESTART IDENTITY CASCADE');
}

/** Fast timings so retry/lease scenarios run in milliseconds. */
export function testConfig(overrides: Partial<ProcessorConfig> = {}): ProcessorConfig {
  return {
    maxAttempts: 5,
    leaseSeconds: 2,
    heartbeatSeconds: 0.3,
    backoffBaseSeconds: 0.01,
    backoffMaxSeconds: 0.05,
    concurrency: 3,
    pollIntervalMs: 20,
    shutdownGraceMs: 2000,
    ...overrides,
  };
}

export const silentLogger: ProcessorLogger = { log: () => {}, warn: () => {}, error: () => {} };

export function makeProcessor(repo: EventsRepository, workerId: string, cfg: ProcessorConfig): EventProcessor {
  return new EventProcessor(repo, cfg, workerId, silentLogger);
}

export function event(eventId: string, simulate?: string, orderId = `ORD-${eventId}`) {
  return {
    eventId,
    type: 'order.created',
    data: { orderId, customerId: 'CUS-42', ...(simulate !== undefined ? { simulate } : {}) },
  };
}

export async function ingest(repo: EventsRepository, body: ReturnType<typeof event>): Promise<void> {
  await repo.ingest(body.eventId, body.type, body, payloadHash(body));
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function waitFor<T>(
  fn: () => Promise<T>,
  predicate: (v: T) => boolean,
  { timeoutMs = 20000, intervalMs = 25 } = {},
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await fn();
    if (predicate(value)) return value;
    if (Date.now() > deadline) throw new Error(`waitFor timed out; last value: ${JSON.stringify(value)}`);
    await sleep(intervalMs);
  }
}

const TERMINAL: EventStatus[] = ['succeeded', 'failed'];

/** Runs processNext() until the event reaches a terminal state (handles backoff waits). */
export async function drainEvent(repo: EventsRepository, proc: EventProcessor, eventId: string): Promise<EventView> {
  return waitFor(
    async () => {
      await proc.processNext();
      return (await repo.getEvent(eventId))!;
    },
    (e) => TERMINAL.includes(e.status),
  );
}

export async function processedOrderCount(pool: Pool, eventId?: string): Promise<number> {
  const { rows } = eventId
    ? await pool.query('SELECT count(*)::int AS n FROM processed_orders WHERE event_id = $1', [eventId])
    : await pool.query('SELECT count(*)::int AS n FROM processed_orders');
  return rows[0].n;
}
