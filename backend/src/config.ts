import { hostname } from 'node:os';
import { randomBytes } from 'node:crypto';

/**
 * All tunables come from the environment so the same image can run as API,
 * worker or migrator, and so tests can shrink timeouts to milliseconds.
 */
export interface ProcessorConfig {
  /** Attempts allowed per retry budget (a manual retry opens a fresh budget). */
  maxAttempts: number;
  /** How long a claim is valid without a heartbeat. */
  leaseSeconds: number;
  /** How often an in-flight attempt extends its lease. Must be well below leaseSeconds. */
  heartbeatSeconds: number;
  /** Exponential backoff: base * 2^(n-1), capped, with jitter. */
  backoffBaseSeconds: number;
  backoffMaxSeconds: number;
  /** Events processed concurrently inside one worker process. */
  concurrency: number;
  /** Idle poll interval when no work is available. */
  pollIntervalMs: number;
  /** How long a stopping worker waits for in-flight attempts before aborting them. */
  shutdownGraceMs: number;
}

export interface AppConfig extends ProcessorConfig {
  databaseUrl: string;
  port: number;
  workerName: string;
}

/** Reads a numeric env var; fails fast at startup on bad values rather than misbehaving later. */
function num(name: string, fallback: number, opts: { min?: number; integer?: boolean } = {}): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value)) throw new Error(`${name} must be a number, got "${raw}"`);
  if (opts.integer && !Number.isInteger(value)) throw new Error(`${name} must be an integer, got "${raw}"`);
  if (opts.min !== undefined && value < opts.min) throw new Error(`${name} must be >= ${opts.min}, got "${raw}"`);
  return value;
}

export function loadProcessorConfig(): ProcessorConfig {
  const leaseSeconds = num('LEASE_SECONDS', 30, { min: 0.1 });
  const heartbeatSeconds = num('HEARTBEAT_SECONDS', leaseSeconds / 3, { min: 0.03 });
  // At least two heartbeats must fit in one lease, so a single slow or lost
  // heartbeat does not let the lease expire under a healthy worker.
  if (heartbeatSeconds >= leaseSeconds / 2) {
    throw new Error('HEARTBEAT_SECONDS must be less than half of LEASE_SECONDS');
  }
  return {
    maxAttempts: num('MAX_ATTEMPTS', 5, { min: 1, integer: true }),
    leaseSeconds,
    heartbeatSeconds,
    backoffBaseSeconds: num('BACKOFF_BASE_SECONDS', 2, { min: 0 }),
    backoffMaxSeconds: num('BACKOFF_MAX_SECONDS', 60, { min: 0 }),
    concurrency: num('WORKER_CONCURRENCY', 5, { min: 1, integer: true }),
    pollIntervalMs: num('POLL_INTERVAL_MS', 500, { min: 10 }),
    shutdownGraceMs: num('SHUTDOWN_GRACE_MS', 5000, { min: 0 }),
  };
}

export function loadConfig(): AppConfig {
  return {
    ...loadProcessorConfig(),
    databaseUrl: process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/webhooks',
    port: num('PORT', 4000, { min: 1, integer: true }),
    workerName: process.env.WORKER_NAME ?? hostname(),
  };
}

/**
 * Unique per process start, so a restarted container is distinguishable from
 * the instance that crashed (e.g. "worker-1/3fa2").
 */
export function makeWorkerId(name: string): string {
  return `${name}/${randomBytes(2).toString('hex')}`;
}
