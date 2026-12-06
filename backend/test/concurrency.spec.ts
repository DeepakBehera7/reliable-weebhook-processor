import { Pool } from 'pg';
import { EventsRepository } from '../src/events/events.repository';
import { createTestPool, event, ingest, makeProcessor, processedOrderCount, resetDb, testConfig, waitFor } from './support/helpers';

/**
 * Several workers competing for the same queue must never claim the same event
 * twice, and every event must end with exactly one processed_orders row.
 */
describe('concurrent workers', () => {
  let pool: Pool;
  let repo: EventsRepository;

  beforeAll(async () => {
    pool = await createTestPool();
    repo = new EventsRepository(pool);
  });
  beforeEach(() => resetDb(pool));
  afterAll(() => pool.end());

  it('never hands the same event to two simultaneous claims', async () => {
    for (let i = 0; i < 60; i++) await ingest(repo, event(`evt_claim_${i}`));

    // 20 claimers, 10 events each, all at once: more demand than supply.
    const batches = await Promise.all(
      Array.from({ length: 20 }, (_, i) => repo.claim(`claimer-${i}`, 10, 30, 5)),
    );
    const claimed = batches.flat().map((c) => c.eventId);

    expect(claimed).toHaveLength(60);
    expect(new Set(claimed).size).toBe(60);
  });

  it('4 workers x 5 slots process 200 events: one processed_orders row each, no overlapping attempts', async () => {
    const N = 200;
    for (let i = 0; i < N; i++) {
      // A mix of immediate successes and transient failures, so events cycle
      // through pending -> processing -> pending -> ... while others are claimed.
      const sim = i % 4 === 0 ? 'fail_then_succeed:2' : i % 4 === 1 ? 'slow:0.05' : 'ok';
      await ingest(repo, event(`evt_par_${i}`, sim));
    }

    const cfg = testConfig({ concurrency: 5 });
    const workers = ['w1', 'w2', 'w3', 'w4'].map((id) => makeProcessor(repo, id, cfg));
    workers.forEach((w) => w.start());
    try {
      await waitFor(
        () => repo.stats(),
        (s) => s.byStatus.succeeded === N,
        { timeoutMs: 45000, intervalMs: 100 },
      );
    } finally {
      await Promise.all(workers.map((w) => w.stop()));
    }

    expect(await processedOrderCount(pool)).toBe(N);
    const dupes = await pool.query('SELECT event_id FROM processed_orders GROUP BY event_id HAVING count(*) > 1');
    expect(dupes.rows).toHaveLength(0);

    // Work was actually spread across workers.
    const perWorker = await pool.query('SELECT DISTINCT worker_id FROM event_attempts');
    expect(perWorker.rows.length).toBeGreaterThan(1);

    // Attempt numbers are 1..n with no gaps, and attempts of one event never overlap in time.
    const overlaps = await pool.query(`
      SELECT a.event_id FROM event_attempts a
      JOIN event_attempts b ON a.event_id = b.event_id AND a.attempt_number < b.attempt_number
      WHERE b.started_at < a.finished_at`);
    expect(overlaps.rows).toHaveLength(0);
    const gaps = await pool.query(`
      SELECT event_id FROM event_attempts GROUP BY event_id
      HAVING max(attempt_number) <> count(*) OR min(attempt_number) <> 1`);
    expect(gaps.rows).toHaveLength(0);

    // fail_then_succeed:2 events took exactly 3 attempts.
    const retried = await pool.query(
      `SELECT DISTINCT attempt_count FROM webhook_events WHERE payload->'data'->>'simulate' = 'fail_then_succeed:2'`,
    );
    expect(retried.rows).toEqual([{ attempt_count: 3 }]);
  });
});
