/**
 * Demonstration scenarios for the webhook processor.
 *
 *   node scripts/demo.ts <scenario>        (Node >= 22.18 runs TypeScript natively)
 *   npx tsx scripts/demo.ts <scenario>     (older Node)
 *
 * Scenarios: duplicate | temporary | permanent | manual-retry | parallel | crash | burst | all
 * Env: API_URL (default http://localhost:4000)
 *
 * No dependencies: built-in fetch + child_process (for `docker kill` in the crash demo).
 */
import { execSync } from 'node:child_process';

const API = process.env.API_URL ?? 'http://localhost:4000';
const RUN = Date.now().toString(36); // unique per run so demos can be repeated

interface Attempt {
  attemptNumber: number;
  workerId: string;
  startedAt: string;
  finishedAt: string | null;
  result: string;
  error: string | null;
}
interface EventView {
  eventId: string;
  status: string;
  attemptCount: number;
  attemptsInCurrentBudget: number;
  lockedBy: string | null;
  deliveryCount: number;
  conflictingDeliveries: number;
  lastError: string | null;
  payload: any;
  processedOrder: { orderId: string | null; processedAt: string } | null;
  attempts: Attempt[];
}

// ---------------------------------------------------------------- helpers

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function body(eventId: string, simulate?: string, orderId = `ORD-${eventId}`) {
  return {
    eventId,
    type: 'order.created',
    data: { orderId, customerId: 'CUS-42', ...(simulate ? { simulate } : {}) },
  };
}

async function post(payload: unknown): Promise<{ status: number; json: any; ms: number }> {
  const t0 = performance.now();
  const res = await fetch(`${API}/webhooks`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(payload),
  });
  return { status: res.status, json: await res.json().catch(() => null), ms: performance.now() - t0 };
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${API}${path}`);
  if (!res.ok) throw new Error(`GET ${path} -> ${res.status}`);
  return res.json() as Promise<T>;
}

const getEvent = (id: string) => get<EventView>(`/events/${encodeURIComponent(id)}`);

async function waitFor(ids: string[], done: (e: EventView) => boolean, timeoutMs: number, label = 'terminal'): Promise<EventView[]> {
  const deadline = Date.now() + timeoutMs;
  let last = '';
  for (;;) {
    const events = await Promise.all(ids.map(getEvent));
    const ready = events.filter(done).length;
    const line = `  waiting for ${label}: ${ready}/${ids.length}`;
    if (line !== last) {
      console.log(line);
      last = line;
    }
    if (ready === ids.length) return events;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await sleep(500);
  }
}

const terminal = (e: EventView) => e.status === 'succeeded' || e.status === 'failed';

function printAttempts(e: EventView): void {
  console.log(`  ${e.eventId}: status=${e.status} attempts=${e.attemptCount}${e.lastError ? ` lastError="${e.lastError}"` : ''}`);
  for (const a of e.attempts) {
    const dur = a.finishedAt ? `${((Date.parse(a.finishedAt) - Date.parse(a.startedAt)) / 1000).toFixed(2)}s` : 'running';
    console.log(`    #${a.attemptNumber} ${a.workerId.padEnd(12)} ${a.result.padEnd(13)} ${dur.padStart(7)}  ${a.error ?? ''}`);
  }
}

function header(title: string): void {
  console.log(`\n=== ${title} ${'='.repeat(Math.max(0, 70 - title.length))}`);
}

function check(cond: boolean, msg: string): void {
  console.log(`  ${cond ? 'PASS' : 'FAIL'}  ${msg}`);
  if (!cond) process.exitCode = 1;
}

// -------------------------------------------------------------- scenarios

async function duplicate(): Promise<void> {
  header('Duplicate event: same eventId delivered 30x simultaneously, then again later');
  const id = `evt_dup_${RUN}`;
  const original = body(id, 'ok', 'ORD-1001');
  const conflicting = body(id, 'always_fail', 'ORD-EVIL');

  // 25 identical + 5 with a different payload, all fired at the same moment.
  const deliveries = [...Array(25).fill(original), ...Array(5).fill(conflicting)];
  const results = await Promise.all(deliveries.map(post));
  const statuses = [...new Set(results.map((r) => r.status))];
  console.log(`  30 concurrent POSTs -> HTTP ${statuses.join(', ')}; new=${results.filter((r) => r.json?.duplicate === false).length}`);

  await waitFor([id], terminal, 60_000);
  for (let i = 0; i < 5; i++) await post(original); // late redeliveries after processing
  await sleep(1500);

  const e = await getEvent(id);
  const rows = await get<unknown[]>(`/processed-orders?eventId=${id}`);
  printAttempts(e);
  console.log(`  deliveries=${e.deliveryCount} conflicting(ignored)=${e.conflictingDeliveries} stored orderId=${e.payload.data.orderId}`);
  console.log(`  processed_orders rows for ${id}:`, rows);
  check(statuses.length === 1 && statuses[0] === 202, 'every delivery got 202 Accepted');
  check(rows.length === 1, 'exactly one processed_orders row');
  check(e.attemptCount === 1, 'processed exactly once');
  console.log(`  SQL check: docker compose exec postgres psql -U postgres -d webhooks -c "SELECT * FROM processed_orders WHERE event_id='${id}'"`);
}

async function temporary(): Promise<void> {
  header('Temporary failure: fail_then_succeed:2');
  const id = `evt_tmp_${RUN}`;
  await post(body(id, 'fail_then_succeed:2'));
  const [e] = await waitFor([id], terminal, 60_000);
  printAttempts(e);
  check(e.status === 'succeeded' && e.attemptCount === 3, 'failed twice, succeeded on attempt 3 (with backoff between)');
}

async function permanent(): Promise<void> {
  header('Permanent failure: always_fail');
  const id = `evt_perm_${RUN}`;
  await post(body(id, 'always_fail'));
  const [e] = await waitFor([id], terminal, 120_000);
  printAttempts(e);
  console.log('  waiting 5s to show no further attempts happen...');
  await sleep(5000);
  const again = await getEvent(id);
  check(e.status === 'failed', `marked failed after ${e.attemptCount} attempts (MAX_ATTEMPTS)`);
  check(again.attemptCount === e.attemptCount, 'retries stopped');
  console.log(`  manual retry: curl -X POST ${API}/events/${id}/retry`);
}

async function manualRetry(): Promise<void> {
  header('Manual retry: fail_then_succeed:7 exceeds the retry cap, then gets a fresh budget');
  const id = `evt_manual_${RUN}`;
  await post(body(id, 'fail_then_succeed:7'));
  let [e] = await waitFor([id], terminal, 120_000);
  printAttempts(e);
  check(e.status === 'failed', `failed after ${e.attemptCount} attempts`);

  const res = await fetch(`${API}/events/${id}/retry`, { method: 'POST' });
  console.log(`  POST /events/${id}/retry -> HTTP ${res.status}`);
  [e] = await waitFor([id], terminal, 120_000);
  printAttempts(e);
  const numbers = e.attempts.map((a) => a.attemptNumber);
  check(numbers.every((n, i) => n === i + 1), 'attempt numbers kept increasing (no reset)');
  check(e.status === 'succeeded', 'succeeded in the second budget once attempt number exceeded 7 (needs MAX_ATTEMPTS >= 4)');
}

async function parallel(): Promise<void> {
  header('Parallel processing: 8 x slow:5');
  const ids = Array.from({ length: 8 }, (_, i) => `evt_par_${RUN}_${i}`);
  const t0 = Date.now();
  await Promise.all(ids.map((id) => post(body(id, 'slow:5'))));
  const events = await waitFor(ids, terminal, 120_000);
  const wall = (Date.now() - t0) / 1000;

  const spans = events.map((e) => {
    const a = e.attempts[e.attempts.length - 1];
    return { id: e.eventId, worker: a.workerId, start: Date.parse(a.startedAt), end: Date.parse(a.finishedAt!) };
  });
  const base = Math.min(...spans.map((s) => s.start));
  for (const s of spans) {
    const offset = Math.round((s.start - base) / 250);
    const width = Math.max(1, Math.round((s.end - s.start) / 250));
    console.log(`  ${s.id.slice(-6).padEnd(7)} ${s.worker.padEnd(12)} ${' '.repeat(offset)}${'#'.repeat(width)}`);
  }
  let maxOverlap = 0;
  for (const s of spans) maxOverlap = Math.max(maxOverlap, spans.filter((o) => o.start <= s.start && o.end > s.start).length);
  const workers = [...new Set(spans.map((s) => s.worker.split('/')[0]))];
  console.log(`  wall time ${wall.toFixed(1)}s for ${ids.length * 5}s of work; max concurrent=${maxOverlap}; workers=${workers.join(', ')}`);
  check(maxOverlap > 1, 'independent events processed concurrently');
  check(workers.length > 1, 'work spread across worker containers');
}

async function crash(): Promise<void> {
  header('Worker crash: docker kill the worker holding a slow event');
  const id = `evt_crash_${RUN}`;
  await post(body(id, 'slow:20'));
  const [claimed] = await waitFor([id], (e) => e.status === 'processing' && !!e.lockedBy, 30_000, 'claim');
  const workerName = claimed.lockedBy!.split('/')[0];
  const container = `webhook-${workerName}`;
  console.log(`  ${id} is being processed by ${claimed.lockedBy} (container ${container})`);

  if (process.argv.includes('--no-kill')) {
    console.log(`  --no-kill given: run "docker kill ${container}" yourself now`);
  } else {
    console.log(`  $ docker kill ${container}`);
    execSync(`docker kill ${container}`, { stdio: 'inherit' });
  }

  console.log('  the event stays "processing" until its lease expires, then another worker reclaims it...');
  const [e] = await waitFor([id], terminal, 180_000);
  printAttempts(e);
  const rows = await get<unknown[]>(`/processed-orders?eventId=${id}`);
  check(e.status === 'succeeded', 'recovered and completed');
  check(e.attempts[0]?.result === 'lease_expired', `attempt #1 by ${workerName} recorded as lease_expired`);
  check(!e.attempts[e.attempts.length - 1].workerId.startsWith(`${workerName}/`), 'completed by a different worker');
  check(rows.length === 1, 'exactly one processed_orders row');
  console.log(`  bring the worker back with: docker compose up -d ${workerName}`);
}

async function burst(): Promise<void> {
  header('Burst: 500 events at once');
  const N = 500;
  const sims = (i: number) => (i % 20 === 0 ? 'always_fail' : i % 10 === 0 ? 'fail_then_succeed:1' : i % 7 === 0 ? 'slow:2' : 'ok');
  const ids = Array.from({ length: N }, (_, i) => `evt_burst_${RUN}_${i}`);

  const t0 = performance.now();
  const results = await Promise.all(ids.map((id, i) => post(body(id, sims(i)))));
  const ingestMs = performance.now() - t0;
  const lat = results.map((r) => r.ms).sort((a, b) => a - b);
  const pct = (p: number) => lat[Math.min(lat.length - 1, Math.floor((p / 100) * lat.length))].toFixed(0);
  console.log(`  ${N} POSTs in ${ingestMs.toFixed(0)}ms; all 202: ${results.every((r) => r.status === 202)}; latency p50=${pct(50)}ms p99=${pct(99)}ms`);

  // While workers chew through the backlog, keep measuring API responsiveness.
  const probes: number[] = [];
  const deadline = Date.now() + 180_000;
  let s: any;
  for (;;) {
    const p0 = performance.now();
    await get('/health');
    probes.push(performance.now() - p0);
    s = await get<any>('/stats');
    const open = s.byStatus.pending + s.byStatus.processing;
    console.log(`  pending=${s.byStatus.pending} processing=${s.byStatus.processing} succeeded=${s.byStatus.succeeded} failed=${s.byStatus.failed} inFlight=${JSON.stringify(s.inFlightByWorker)}`);
    if (open === 0) break;
    if (Date.now() > deadline) throw new Error('burst did not drain in time');
    await sleep(1000);
  }
  const ours = await get<EventView[]>(`/events?limit=1000`);
  const burstEvents = ours.filter((e) => e.eventId.startsWith(`evt_burst_${RUN}_`));
  const nonTerminal = burstEvents.filter((e) => !terminal(e)).length;
  const succeeded = burstEvents.filter((e) => e.status === 'succeeded').length;
  const withOrder = burstEvents.filter((e) => e.processedOrder).length;
  console.log(`  /health while draining: max ${Math.max(...probes).toFixed(0)}ms over ${probes.length} probes`);
  check(burstEvents.length === N && nonTerminal === 0, 'every burst event reached a terminal state');
  check(succeeded === withOrder, `${succeeded} succeeded, each with its processed_orders row`);
  check(s.eventsWithDuplicateOrders === 0, 'no event has more than one processed_orders row');
}

// ------------------------------------------------------------------- main

const scenarios: Record<string, () => Promise<void>> = {
  duplicate,
  temporary,
  permanent,
  'manual-retry': manualRetry,
  parallel,
  crash,
  burst,
};

async function main(): Promise<void> {
  const name = process.argv[2];
  try {
    await get('/health');
  } catch {
    console.error(`API not reachable at ${API}. Is "docker compose up" running?`);
    process.exit(1);
  }
  if (name === 'all') {
    for (const key of ['duplicate', 'temporary', 'permanent', 'parallel', 'crash', 'burst']) await scenarios[key]();
    return;
  }
  const fn = scenarios[name];
  if (!fn) {
    console.error(`usage: node scripts/demo.ts <${[...Object.keys(scenarios), 'all'].join('|')}> [--no-kill]`);
    process.exit(1);
  }
  await fn();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
