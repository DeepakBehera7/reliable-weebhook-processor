import { Pool } from 'pg';
import { EventsRepository, extractOrderId } from '../src/events/events.repository';
import {
  createTestPool,
  drainEvent,
  event,
  ingest,
  makeProcessor,
  processedOrderCount,
  resetDb,
  sleep,
  testConfig,
  waitFor,
} from './support/helpers';

/**
 * Crash scenarios are reproduced deterministically by driving the repository
 * directly as a "worker" that claims and then stops responding - exactly what
 * `docker kill` does to a real worker.
 */
describe('crash recovery and lease fencing', () => {
  let pool: Pool;
  let repo: EventsRepository;
  const LEASE = 0.5;

  beforeAll(async () => {
    pool = await createTestPool();
    repo = new EventsRepository(pool);
  });
  beforeEach(() => resetDb(pool));
  afterAll(() => pool.end());

  it('an event claimed by a worker that died is recovered by another worker after the lease expires', async () => {
    await ingest(repo, event('evt_crash', 'ok'));
    const [dead] = await repo.claim('worker-dead', 1, LEASE, 5); // claims, then "gets SIGKILLed"
    expect(dead.attemptNumber).toBe(1);

    const survivor = makeProcessor(repo, 'worker-alive', testConfig({ leaseSeconds: LEASE, heartbeatSeconds: 0.1 }));
    expect(await survivor.processNext()).toBe(false); // lease still valid: hands off

    await sleep(LEASE * 1000 + 100);
    const done = await drainEvent(repo, survivor, 'evt_crash');

    expect(done.status).toBe('succeeded');
    expect(done.attempts.map((a) => [a.attemptNumber, a.workerId, a.result])).toEqual([
      [1, 'worker-dead', 'lease_expired'],
      [2, 'worker-alive', 'succeeded'],
    ]);
    expect(await processedOrderCount(pool, 'evt_crash')).toBe(1);
  });

  it('a crash after writing processed_orders but before commit leaves no row, and recovery writes exactly one', async () => {
    await ingest(repo, event('evt_midcrash', 'ok'));
    const [claim] = await repo.claim('worker-dead', 1, LEASE, 5);

    // Replay what completeSuccess does, then kill the connection before COMMIT
    // (the socket dies with the process, like `docker kill`).
    const client = await pool.connect();
    await client.query('BEGIN');
    await client.query('INSERT INTO processed_orders (order_id, event_id) VALUES ($1, $2)', [
      extractOrderId(claim.payload),
      claim.eventId,
    ]);
    await client.query(
      "UPDATE webhook_events SET status = 'succeeded', locked_by = NULL, lease_token = NULL, lease_expires_at = NULL WHERE id = $1",
      [claim.id],
    );
    client.on('error', () => undefined);
    (client as any).connection.stream.destroy();
    client.release(true);

    // Postgres rolls the transaction back once it notices the dead socket.
    await waitFor(() => processedOrderCount(pool, 'evt_midcrash'), (n) => n === 0);
    expect((await repo.getEvent('evt_midcrash'))!.status).toBe('processing');

    await sleep(LEASE * 1000 + 100);
    const survivor = makeProcessor(repo, 'worker-alive', testConfig({ leaseSeconds: LEASE, heartbeatSeconds: 0.1 }));
    const done = await drainEvent(repo, survivor, 'evt_midcrash');

    expect(done.status).toBe('succeeded');
    expect(done.attemptCount).toBe(2);
    expect(await processedOrderCount(pool, 'evt_midcrash')).toBe(1);
  });

  it('a stalled worker whose lease was taken over cannot commit (fencing)', async () => {
    await ingest(repo, event('evt_zombie', 'ok'));
    const [zombie] = await repo.claim('worker-zombie', 1, LEASE, 5);
    await sleep(LEASE * 1000 + 100); // zombie stalls (GC pause, partition...) past its lease

    const [fresh] = await repo.claim('worker-fresh', 1, LEASE, 5);
    expect(fresh.eventId).toBe('evt_zombie');
    expect(fresh.attemptNumber).toBe(2);

    // Zombie wakes up and tries to finish: rejected, nothing written.
    expect(await repo.completeSuccess(zombie)).toBe('lease_lost');
    expect(await repo.heartbeat(zombie.id, zombie.leaseToken, LEASE)).toBe(false);
    expect((await repo.completeFailure(zombie, 'late', { permanent: false, backoffSeconds: 0, maxAttempts: 5 })).outcome).toBe(
      'lease_lost',
    );
    expect(await processedOrderCount(pool, 'evt_zombie')).toBe(0);

    expect(await repo.completeSuccess(fresh)).toBe('completed');
    expect(await processedOrderCount(pool, 'evt_zombie')).toBe(1);
    const e = (await repo.getEvent('evt_zombie'))!;
    expect(e.attempts.map((a) => a.result)).toEqual(['lease_expired', 'succeeded']);
  });

  it('heartbeats keep a slow event (longer than the lease) from being reclaimed', async () => {
    await ingest(repo, event('evt_slow', 'slow:2')); // 2s of work with a 0.5s lease
    const cfg = testConfig({ leaseSeconds: LEASE, heartbeatSeconds: 0.1 });
    const owner = makeProcessor(repo, 'worker-owner', cfg);
    const rival = makeProcessor(repo, 'worker-rival', cfg);

    const ownerDone = owner.processNext();
    const deadline = Date.now() + 2500;
    let rivalClaims = 0;
    while (Date.now() < deadline) {
      if (await rival.processNext()) rivalClaims++;
      await sleep(50);
    }
    await ownerDone;

    expect(rivalClaims).toBe(0);
    const e = (await repo.getEvent('evt_slow'))!;
    expect(e.status).toBe('succeeded');
    expect(e.attemptCount).toBe(1);
    expect(e.attempts[0].workerId).toBe('worker-owner');
    expect(await processedOrderCount(pool, 'evt_slow')).toBe(1);
  });

  it('a crash on the last attempt of the budget marks the event failed instead of retrying forever', async () => {
    await ingest(repo, event('evt_poison', 'slow:60'));
    await repo.claim('worker-dead', 1, LEASE, 1); // maxAttempts = 1, then crash
    await sleep(LEASE * 1000 + 100);

    expect(await repo.claim('worker-alive', 1, LEASE, 1)).toEqual([]);
    const e = (await repo.getEvent('evt_poison'))!;
    expect(e.status).toBe('failed');
    expect(e.lastError).toMatch(/lease expired/);
    expect(e.attempts.map((a) => a.result)).toEqual(['lease_expired']);
  });
});
