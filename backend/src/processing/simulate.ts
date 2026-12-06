/**
 * Failure simulation contract (data.simulate):
 *   absent | "ok"          -> succeeds
 *   "fail_then_succeed:N"  -> fails while attemptNumber <= N (global attempt number), then succeeds
 *   "always_fail"          -> fails on every attempt
 *   "slow:N"               -> takes N seconds (decimals allowed), then succeeds
 * Anything else is a permanent (non-retryable) failure: retrying cannot fix it.
 */
export type Simulation =
  | { kind: 'ok' }
  | { kind: 'fail_then_succeed'; failures: number }
  | { kind: 'always_fail' }
  | { kind: 'slow'; seconds: number }
  | { kind: 'invalid'; reason: string };

/** A failed attempt. `retryable` decides between scheduling a retry and failing permanently. */
export class ProcessingError extends Error {
  constructor(
    message: string,
    readonly retryable: boolean,
  ) {
    super(message);
    this.name = 'ProcessingError';
  }
}

/** Parses data.simulate. Never throws: anything unrecognised becomes { kind: 'invalid' }. */
export function parseSimulation(raw: unknown): Simulation {
  if (raw === undefined || raw === null) return { kind: 'ok' };
  if (typeof raw !== 'string') return { kind: 'invalid', reason: `simulate must be a string, got ${typeof raw}` };
  const value = raw.trim().toLowerCase();
  if (value === '' || value === 'ok') return { kind: 'ok' };
  if (value === 'always_fail') return { kind: 'always_fail' };

  let m = /^fail_then_succeed:(\d+)$/.exec(value);
  if (m) return { kind: 'fail_then_succeed', failures: Number(m[1]) };

  m = /^slow:(\d+(?:\.\d+)?)$/.exec(value);
  if (m) return { kind: 'slow', seconds: Number(m[1]) };

  return { kind: 'invalid', reason: `unsupported simulate value "${raw}"` };
}

/**
 * Performs the simulated work for one attempt: resolves on success, throws
 * ProcessingError on failure, and rejects early if `signal` is aborted (lease
 * lost or shutdown) so a slow attempt does not keep running for nothing.
 */
export async function runSimulation(sim: Simulation, attemptNumber: number, signal: AbortSignal): Promise<void> {
  switch (sim.kind) {
    case 'ok':
      return;
    case 'fail_then_succeed':
      if (attemptNumber <= sim.failures) {
        throw new ProcessingError(
          `simulated failure: attempt ${attemptNumber} of fail_then_succeed:${sim.failures}`,
          true,
        );
      }
      return;
    case 'always_fail':
      throw new ProcessingError('simulated failure: always_fail', true);
    case 'slow':
      await abortableSleep(sim.seconds * 1000, signal);
      return;
    case 'invalid':
      throw new ProcessingError(sim.reason, false);
  }
}

// setTimeout overflows above ~24.8 days, so long sleeps are chunked.
const MAX_TIMER_MS = 2 ** 31 - 1;

/** setTimeout-based sleep that rejects with the abort reason as soon as `signal` fires. */
export async function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  let remaining = ms;
  while (remaining > 0) {
    if (signal?.aborted) throw signal.reason ?? new Error('aborted');
    const chunk = Math.min(remaining, MAX_TIMER_MS);
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      }, chunk);
      const onAbort = () => {
        clearTimeout(timer);
        reject(signal!.reason ?? new Error('aborted'));
      };
      signal?.addEventListener('abort', onAbort, { once: true });
    });
    remaining -= chunk;
  }
}
