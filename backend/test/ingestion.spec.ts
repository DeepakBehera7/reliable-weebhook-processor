import { INestApplication, ValidationPipe } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Pool } from 'pg';
import request from 'supertest';
import { AppModule } from '../src/app.module';
import { PG_POOL } from '../src/db/database.module';
import { EventsRepository } from '../src/events/events.repository';
import { createTestPool, drainEvent, event, makeProcessor, processedOrderCount, resetDb, testConfig } from './support/helpers';

/**
 * Duplicate protection at the HTTP boundary: concurrent deliveries of the same
 * eventId must produce one stored event (first payload wins) and, after
 * processing, exactly one processed_orders row.
 */
describe('POST /webhooks - duplicate deliveries', () => {
  let pool: Pool;
  let app: INestApplication;
  let repo: EventsRepository;

  beforeAll(async () => {
    pool = await createTestPool();
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(PG_POOL)
      .useValue(pool)
      .compile();
    app = moduleRef.createNestApplication({ logger: false });
    app.useGlobalPipes(new ValidationPipe({ whitelist: false, transform: false }));
    await app.init();
    repo = moduleRef.get(EventsRepository);
  });

  beforeEach(() => resetDb(pool));

  afterAll(async () => {
    await app.close().catch(() => undefined); // closes the shared pool via DatabaseModule
  });

  it('stores exactly one event when 50 deliveries race, and every one gets 202', async () => {
    const bodies = Array.from({ length: 50 }, (_, i) => ({
      ...event('evt_race'),
      data: { orderId: 'ORD-1001', customerId: 'CUS-42', variant: i }, // all payloads differ
    }));

    const responses = await Promise.all(
      bodies.map((b) => request(app.getHttpServer()).post('/webhooks').send(b)),
    );

    expect(responses.map((r) => r.status)).toEqual(Array(50).fill(202));
    // Exactly one request won the insert; the other 49 were acknowledged as duplicates.
    expect(responses.filter((r) => r.body.duplicate === false)).toHaveLength(1);

    const { rows } = await pool.query("SELECT payload, delivery_count, conflicting_deliveries FROM webhook_events WHERE event_id = 'evt_race'");
    expect(rows).toHaveLength(1);
    expect(rows[0].delivery_count).toBe(50);
    expect(rows[0].conflicting_deliveries).toBe(49);
    // The stored payload is the one from the winning request.
    const winner = responses.findIndex((r) => r.body.duplicate === false);
    expect(rows[0].payload).toEqual(bodies[winner]);
  });

  it('keeps the first payload when a later delivery differs, and processes it once', async () => {
    const first = event('evt_123', 'ok', 'ORD-1001');
    const conflicting = event('evt_123', 'always_fail', 'ORD-9999');

    await request(app.getHttpServer()).post('/webhooks').send(first).expect(202);
    const later = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        request(app.getHttpServer()).post('/webhooks').send(i % 2 ? conflicting : first),
      ),
    );
    expect(later.every((r) => r.status === 202 && r.body.duplicate === true)).toBe(true);

    const stored = await repo.getEvent('evt_123');
    expect(stored!.payload).toEqual(first);
    expect(stored!.deliveryCount).toBe(21);
    expect(stored!.conflictingDeliveries).toBe(10);

    // Two workers drain it; the first payload ("ok", ORD-1001) is what gets processed.
    const cfg = testConfig();
    const a = makeProcessor(repo, 'worker-a', cfg);
    const b = makeProcessor(repo, 'worker-b', cfg);
    await Promise.all([a.processNext(), b.processNext()]);
    const done = await drainEvent(repo, a, 'evt_123');
    expect(done.status).toBe('succeeded');
    expect(done.attemptCount).toBe(1);

    // Redelivery after completion is still a no-op.
    await request(app.getHttpServer()).post('/webhooks').send(first).expect(202);
    await a.processNext();

    expect(await processedOrderCount(pool, 'evt_123')).toBe(1);
    const { rows } = await pool.query("SELECT order_id FROM processed_orders WHERE event_id = 'evt_123'");
    expect(rows[0].order_id).toBe('ORD-1001');
  });

  it('rejects a malformed envelope with 400 and stores nothing', async () => {
    await request(app.getHttpServer()).post('/webhooks').send({ type: 'order.created', data: {} }).expect(400);
    await request(app.getHttpServer()).post('/webhooks').send({ eventId: 'x', type: 'order.created' }).expect(400);
    const { rows } = await pool.query('SELECT count(*)::int AS n FROM webhook_events');
    expect(rows[0].n).toBe(0);
  });
});
