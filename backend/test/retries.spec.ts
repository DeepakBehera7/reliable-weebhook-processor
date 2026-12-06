import { Pool } from 'pg';
import { EventsRepository } from '../src/events/events.repository';
import { backoffSeconds } from '../src/processing/backoff';
import { parseSimulation } from '../src/processing/simulate';
import {
  createTestPool,
  drainEvent,
  event,
  ingest,
  makeProcessor,
  processedOrderCount,
  resetDb,
  testConfig,
} from './support/helpers';

describe('retries, permanent failure and manual retry', () => {
  let pool: Pool;
  let repo: EventsRepository;

  beforeAll(async () => {
    pool = await createTestPool();
    repo = new EventsRepository(pool);
  });
  beforeEach(() => resetDb(pool));
  afterAll(() => pool.end());

  it('fail_then_succeed:2 fails twice, then succeeds on attempt 3 with one business row', async () => {
    await ingest(repo, event('evt_tmp', 'fail_then_succeed:2'));
    const done = await drainEvent(repo, makeProcessor(repo, 'w1', testConfig()), 'evt_tmp');

    expect(done.status).toBe('succeeded');
    expect(done.attempts.map((a) => [a.attemptNumber, a.result])).toEqual([
      [1, 'failed'],
      [2, 'failed'],
      [3, 'succeeded'],
    ]);
    expect(done.attempts[0].error).toMatch(/simulated failure/);
    expect(await processedOrderCount(pool, 'evt_tmp')).toBe(1);
  });

  it('always_fail stops after maxAttempts and is never picked up again', async () => {
    await ingest(repo, event('evt_perm', 'always_fail'));
    const proc = makeProcessor(repo, 'w1', testConfig({ maxAttempts: 3 }));
    const done = await drainEvent(repo, proc, 'evt_perm');

    expect(done.status).toBe('failed');
    expect(done.attemptCount).toBe(3);
    expect(done.lastError).toMatch(/always_fail/);

    // Retries have stopped: further polling claims nothing.
    for (let i = 0; i < 5; i++) expect(await proc.processNext()).toBe(false);
    expect((await repo.getEvent('evt_perm'))!.attemptCount).toBe(3);
    expect(await processedOrderCount(pool, 'evt_perm')).toBe(0);
  });

  it('waits for the backoff before retrying', async () => {
    await ingest(repo, event('evt_backoff', 'fail_then_succeed:1'));
    const proc = makeProcessor(repo, 'w1', testConfig({ backoffBaseSeconds: 30, backoffMaxSeconds: 30 }));

    expect(await proc.processNext()).toBe(true); // attempt 1 fails
    const e = (await repo.getEvent('evt_backoff'))!;
    expect(e.status).toBe('pending');
    expect(new Date(e.nextAttemptAt!).getTime()).toBeGreaterThan(Date.now() + 10_000);
    expect(await proc.processNext()).toBe(false); // not due yet
  });

  it('a retry count above the cap fails; manual retry gives a fresh budget and attempt numbers continue', async () => {
    await ingest(repo, event('evt_manual', 'fail_then_succeed:4'));
    const proc = makeProcessor(repo, 'w1', testConfig({ maxAttempts: 3 }));

    let e = await drainEvent(repo, proc, 'evt_manual');
    expect(e.status).toBe('failed');
    expect(e.attemptCount).toBe(3);

    const retry = await repo.manualRetry('evt_manual');
    expect(retry.outcome).toBe('ok');
    if (retry.outcome === 'ok') {
      expect(retry.event.status).toBe('pending');
      expect(retry.event.attemptsInCurrentBudget).toBe(0);
    }

    e = await drainEvent(repo, proc, 'evt_manual');
    expect(e.status).toBe('succeeded');
    // Attempt 4 still fails (4 <= N), attempt 5 succeeds. Numbers never reset.
    expect(e.attempts.map((a) => [a.attemptNumber, a.result])).toEqual([
      [1, 'failed'],
      [2, 'failed'],
      [3, 'failed'],
      [4, 'failed'],
      [5, 'succeeded'],
    ]);
    expect(await processedOrderCount(pool, 'evt_manual')).toBe(1);

    // Only failed events can be manually retried.
    expect((await repo.manualRetry('evt_manual')).outcome).toBe('not_failed');
    expect((await repo.manualRetry('does-not-exist')).outcome).toBe('not_found');
  });

  it('an unsupported simulate value fails permanently without retries', async () => {
    await ingest(repo, event('evt_bad', 'explode:now'));
    const done = await drainEvent(repo, makeProcessor(repo, 'w1', testConfig()), 'evt_bad');
    expect(done.status).toBe('failed');
    expect(done.attemptCount).toBe(1);
    expect(done.lastError).toMatch(/unsupported simulate value/);
  });

  it('parses the simulate contract, including awkward values', () => {
    expect(parseSimulation(undefined)).toEqual({ kind: 'ok' });
    expect(parseSimulation('ok')).toEqual({ kind: 'ok' });
    expect(parseSimulation('fail_then_succeed:0')).toEqual({ kind: 'fail_then_succeed', failures: 0 });
    expect(parseSimulation('fail_then_succeed:1000000')).toEqual({ kind: 'fail_then_succeed', failures: 1000000 });
    expect(parseSimulation('slow:2.5')).toEqual({ kind: 'slow', seconds: 2.5 });
    expect(parseSimulation('slow:-1').kind).toBe('invalid');
    expect(parseSimulation('fail_then_succeed:abc').kind).toBe('invalid');
    expect(parseSimulation(42).kind).toBe('invalid');
  });

  it('backoff grows exponentially and is capped', () => {
    const noJitter = () => 1;
    expect(backoffSeconds(1, 2, 60, noJitter)).toBe(2);
    expect(backoffSeconds(3, 2, 60, noJitter)).toBe(8);
    expect(backoffSeconds(50, 2, 60, noJitter)).toBe(60);
    expect(backoffSeconds(3, 2, 60, () => 0)).toBe(4); // equal jitter: never below half
  });
});
