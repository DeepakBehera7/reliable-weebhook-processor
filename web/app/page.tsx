'use client';

/**
 * Operations page: a single client component that polls the API every 2s.
 * It reads GET /events and GET /stats, and can send test webhooks and trigger
 * manual retries. Rendered fully in the browser, so it talks to the API
 * directly (CORS is enabled on the API); there is no Next.js server logic.
 */

import { Fragment, useCallback, useEffect, useState, type CSSProperties } from 'react';

// Inlined at build time (NEXT_PUBLIC_*). Must be reachable from the *browser*,
// hence localhost:4000 rather than the compose-internal http://api:4000.
const API = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:4000';

// Response shapes, mirroring backend/src/events/events.types.ts.
type Status = 'pending' | 'processing' | 'succeeded' | 'failed';

interface Attempt {
  attemptNumber: number;
  workerId: string;
  startedAt: string;
  finishedAt: string | null;
  result: 'running' | 'succeeded' | 'failed' | 'lease_expired';
  error: string | null;
}

interface EventRow {
  eventId: string;
  type: string;
  status: Status;
  payload: unknown;
  attemptCount: number;
  attemptsInCurrentBudget: number;
  nextAttemptAt: string | null;
  lockedBy: string | null;
  leaseExpiresAt: string | null;
  lastError: string | null;
  deliveryCount: number;
  conflictingDeliveries: number;
  receivedAt: string;
  completedAt: string | null;
  processedOrder: { orderId: string | null; processedAt: string } | null;
  attempts: Attempt[];
}

interface Stats {
  events: number;
  deliveries: number;
  byStatus: Record<Status, number>;
  processedOrders: number;
  eventsWithDuplicateOrders: number;
  expiredLeases: number;
  inFlightByWorker: Record<string, number>;
  attempts: number;
}

const STATUS_COLORS: Record<string, string> = {
  pending: '#9a6700',
  processing: '#0969da',
  succeeded: '#1a7f37',
  failed: '#cf222e',
  running: '#0969da',
  lease_expired: '#8250df',
};

export default function OperationsPage() {
  const [events, setEvents] = useState<EventRow[]>([]);
  const [stats, setStats] = useState<Stats | null>(null);
  const [filter, setFilter] = useState<'' | Status>('');
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);

  // Fetch events and stats together so the counters and the table match.
  const load = useCallback(async () => {
    try {
      const qs = new URLSearchParams({ limit: '300', ...(filter ? { status: filter } : {}) });
      const [ev, st] = await Promise.all([
        fetch(`${API}/events?${qs}`, { cache: 'no-store' }).then(okJson<EventRow[]>),
        fetch(`${API}/stats`, { cache: 'no-store' }).then(okJson<Stats>),
      ]);
      setEvents(ev);
      setStats(st);
      setError(null);
      setLastUpdated(new Date());
    } catch (e) {
      setError(`Cannot reach API at ${API}: ${(e as Error).message}`);
    }
  }, [filter]);

  // Load now, then poll while auto-refresh is on. Re-subscribes when the filter
  // changes (load is recreated) and clears the timer on unmount.
  useEffect(() => {
    void load();
    if (!autoRefresh) return;
    const t = setInterval(load, 2000);
    return () => clearInterval(t);
  }, [load, autoRefresh]);

  // Manual retry. The API answers 409 if the event is no longer 'failed'
  // (e.g. someone already retried it), which we surface as an alert.
  const retry = async (eventId: string) => {
    const res = await fetch(`${API}/events/${encodeURIComponent(eventId)}/retry`, { method: 'POST' });
    if (!res.ok) alert(`Retry failed: ${(await res.json().catch(() => ({}))).message ?? res.status}`);
    void load();
  };

  const toggle = (id: string) =>
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });

  return (
    <main>
      <header style={{ display: 'flex', alignItems: 'baseline', gap: 16, flexWrap: 'wrap' }}>
        <h1 style={{ margin: '0 0 12px', fontSize: 22 }}>Webhook Processor - Operations</h1>
        <span style={{ color: '#59636e' }}>
          {lastUpdated ? `updated ${lastUpdated.toLocaleTimeString()}` : 'loading...'}
        </span>
      </header>

      {error && <div style={{ ...card, borderColor: '#cf222e', color: '#cf222e', marginBottom: 12 }}>{error}</div>}

      {stats && <StatsBar stats={stats} />}

      <SendEventForm onSent={load} />

      <div style={{ display: 'flex', gap: 12, alignItems: 'center', margin: '12px 0' }}>
        <label>
          Status:{' '}
          <select value={filter} onChange={(e) => setFilter(e.target.value as '' | Status)}>
            <option value="">all</option>
            <option value="pending">pending</option>
            <option value="processing">processing</option>
            <option value="succeeded">succeeded</option>
            <option value="failed">failed</option>
          </select>
        </label>
        <label>
          <input type="checkbox" checked={autoRefresh} onChange={(e) => setAutoRefresh(e.target.checked)} /> auto-refresh
          (2s)
        </label>
        <button onClick={() => void load()}>Refresh</button>
        <span style={{ color: '#59636e' }}>showing latest {events.length} events</span>
      </div>

      <div style={{ ...card, padding: 0, overflowX: 'auto' }}>
        <table style={{ borderCollapse: 'collapse', width: '100%' }}>
          <thead>
            <tr style={{ background: '#f6f8fa', textAlign: 'left' }}>
              {['', 'Event', 'Status', 'Attempts', 'Worker / lease', 'Deliveries', 'Received', 'Done / next try', 'Last error', ''].map(
                (h, i) => (
                  <th key={i} style={th}>
                    {h}
                  </th>
                ),
              )}
            </tr>
          </thead>
          <tbody>
            {events.map((e) => (
              <Fragment key={e.eventId}>
                <tr style={{ borderTop: '1px solid #d1d9e0' }}>
                  <td style={td}>
                    <button onClick={() => toggle(e.eventId)} style={{ width: 28 }}>
                      {expanded.has(e.eventId) ? '-' : '+'}
                    </button>
                  </td>
                  <td style={td}>
                    <code>{e.eventId}</code>
                    <div style={{ color: '#59636e', fontSize: 12 }}>
                      {e.type} · simulate={String((e.payload as any)?.data?.simulate ?? 'ok')}
                    </div>
                  </td>
                  <td style={td}>
                    <Badge value={e.status} />
                    {e.processedOrder && <div style={{ fontSize: 12, color: '#1a7f37' }}>order {e.processedOrder.orderId}</div>}
                  </td>
                  <td style={td}>
                    {e.attemptCount}
                    {e.attemptCount !== e.attemptsInCurrentBudget && (
                      <span style={{ color: '#59636e', fontSize: 12 }}> ({e.attemptsInCurrentBudget} this budget)</span>
                    )}
                  </td>
                  <td style={td}>
                    {e.lockedBy ?? '-'}
                    {e.leaseExpiresAt && <div style={{ fontSize: 12, color: '#59636e' }}>lease until {time(e.leaseExpiresAt)}</div>}
                  </td>
                  <td style={td}>
                    {e.deliveryCount}
                    {e.conflictingDeliveries > 0 && (
                      <div style={{ fontSize: 12, color: '#9a6700' }}>{e.conflictingDeliveries} conflicting ignored</div>
                    )}
                  </td>
                  <td style={td}>{time(e.receivedAt)}</td>
                  <td style={td}>{e.completedAt ? time(e.completedAt) : e.nextAttemptAt ? `retry ${time(e.nextAttemptAt)}` : '-'}</td>
                  <td style={{ ...td, color: '#cf222e', maxWidth: 320 }}>{e.lastError ?? ''}</td>
                  <td style={td}>{e.status === 'failed' && <button onClick={() => void retry(e.eventId)}>Retry</button>}</td>
                </tr>
                {expanded.has(e.eventId) && (
                  <tr>
                    <td />
                    <td colSpan={9} style={{ ...td, background: '#fbfcfd' }}>
                      <AttemptTable attempts={e.attempts} />
                      <pre style={{ fontSize: 12, background: '#f6f8fa', padding: 8, margin: '8px 0 0' }}>
                        {JSON.stringify(e.payload, null, 2)}
                      </pre>
                    </td>
                  </tr>
                )}
              </Fragment>
            ))}
            {events.length === 0 && (
              <tr>
                <td colSpan={10} style={{ ...td, textAlign: 'center', color: '#59636e', padding: 24 }}>
                  No events yet. Send one with the form above or run a demo script.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </main>
  );
}

/** Counter tiles. "events with >1 order row" turns red if duplicate protection ever fails. */
function StatsBar({ stats }: { stats: Stats }) {
  const items: [string, string | number, string?][] = [
    ['events', stats.events],
    ['deliveries', stats.deliveries],
    ['pending', stats.byStatus.pending, STATUS_COLORS.pending],
    ['processing', stats.byStatus.processing, STATUS_COLORS.processing],
    ['succeeded', stats.byStatus.succeeded, STATUS_COLORS.succeeded],
    ['failed', stats.byStatus.failed, STATUS_COLORS.failed],
    ['processed_orders rows', stats.processedOrders],
    ['events with >1 order row', stats.eventsWithDuplicateOrders, stats.eventsWithDuplicateOrders ? '#cf222e' : undefined],
    ['expired leases', stats.expiredLeases],
    ['attempts', stats.attempts],
  ];
  const workers = Object.entries(stats.inFlightByWorker);
  return (
    <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 12 }}>
      {items.map(([label, value, color]) => (
        <div key={label} style={{ ...card, minWidth: 90 }}>
          <div style={{ fontSize: 20, fontWeight: 600, color }}>{value}</div>
          <div style={{ fontSize: 12, color: '#59636e' }}>{label}</div>
        </div>
      ))}
      <div style={{ ...card, minWidth: 160 }}>
        <div style={{ fontSize: 12, color: '#59636e', marginBottom: 4 }}>in flight by worker</div>
        {workers.length === 0 ? <span style={{ color: '#59636e' }}>idle</span> : workers.map(([w, n]) => <div key={w}>{w}: {n}</div>)}
      </div>
    </div>
  );
}

/**
 * Sends a test webhook. "copies" fires that many identical POSTs at the same
 * time, a quick way to see duplicate protection from the UI.
 */
function SendEventForm({ onSent }: { onSent: () => void }) {
  const [eventId, setEventId] = useState('');
  const [simulate, setSimulate] = useState('ok');
  const [copies, setCopies] = useState(1);
  const [msg, setMsg] = useState('');

  const send = async () => {
    const id = eventId.trim() || `evt_ui_${Date.now()}`;
    const body = { eventId: id, type: 'order.created', data: { orderId: `ORD-${id}`, customerId: 'CUS-42', simulate } };
    const results = await Promise.all(
      Array.from({ length: copies }, () =>
        fetch(`${API}/webhooks`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then(
          (r) => r.status,
        ),
      ),
    );
    setMsg(`sent ${copies}x ${id}: HTTP ${[...new Set(results)].join(', ')}`);
    onSent();
  };

  return (
    <div style={{ ...card, display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
      <strong>Send test event</strong>
      <input placeholder="eventId (auto)" value={eventId} onChange={(e) => setEventId(e.target.value)} />
      <input
        list="simulate-values"
        value={simulate}
        onChange={(e) => setSimulate(e.target.value)}
        style={{ width: 180 }}
        title="simulate"
      />
      <datalist id="simulate-values">
        <option value="ok" />
        <option value="fail_then_succeed:2" />
        <option value="always_fail" />
        <option value="slow:10" />
      </datalist>
      <label>
        copies (simultaneous){' '}
        <input type="number" min={1} max={100} value={copies} onChange={(e) => setCopies(Math.max(1, Number(e.target.value)))} style={{ width: 60 }} />
      </label>
      <button onClick={() => void send()}>Send</button>
      <span style={{ color: '#59636e' }}>{msg}</span>
    </div>
  );
}

/** Processing history of one event: every attempt, which worker ran it, outcome and error. */
function AttemptTable({ attempts }: { attempts: Attempt[] }) {
  if (attempts.length === 0) return <em style={{ color: '#59636e' }}>No attempts yet.</em>;
  return (
    <table style={{ borderCollapse: 'collapse', fontSize: 13 }}>
      <thead>
        <tr style={{ textAlign: 'left' }}>
          {['#', 'Worker', 'Started', 'Finished', 'Duration', 'Result', 'Error'].map((h) => (
            <th key={h} style={{ ...th, padding: '4px 10px' }}>
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {attempts.map((a) => (
          <tr key={a.attemptNumber}>
            <td style={tdSmall}>{a.attemptNumber}</td>
            <td style={tdSmall}>
              <code>{a.workerId}</code>
            </td>
            <td style={tdSmall}>{time(a.startedAt)}</td>
            <td style={tdSmall}>{a.finishedAt ? time(a.finishedAt) : '-'}</td>
            <td style={tdSmall}>
              {a.finishedAt ? `${((Date.parse(a.finishedAt) - Date.parse(a.startedAt)) / 1000).toFixed(2)}s` : '-'}
            </td>
            <td style={tdSmall}>
              <Badge value={a.result} />
            </td>
            <td style={{ ...tdSmall, color: '#cf222e' }}>{a.error ?? ''}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Badge({ value }: { value: string }) {
  const color = STATUS_COLORS[value] ?? '#59636e';
  return (
    <span style={{ color, border: `1px solid ${color}`, borderRadius: 10, padding: '1px 8px', fontSize: 12, whiteSpace: 'nowrap' }}>
      {value}
    </span>
  );
}

async function okJson<T>(res: Response): Promise<T> {
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json() as Promise<T>;
}

/** Local time with milliseconds: attempts are often only milliseconds apart. */
function time(iso: string): string {
  const d = new Date(iso);
  return `${d.toLocaleTimeString()}.${String(d.getMilliseconds()).padStart(3, '0')}`;
}

const card: CSSProperties = { background: '#fff', border: '1px solid #d1d9e0', borderRadius: 6, padding: '8px 12px' };
const th: CSSProperties = { padding: '8px 10px', fontWeight: 600, fontSize: 12, color: '#59636e', whiteSpace: 'nowrap' };
const td: CSSProperties = { padding: '8px 10px', verticalAlign: 'top' };
const tdSmall: CSSProperties = { padding: '3px 10px', verticalAlign: 'top' };
