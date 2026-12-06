import type { ProcessorConfig } from '../config';
import type { EventsRepository } from '../events/events.repository';
import type { ClaimedEvent } from '../events/events.types';
import { backoffSeconds } from './backoff';
import { abortableSleep, parseSimulation, ProcessingError, runSimulation } from './simulate';

export interface ProcessorLogger {
  log(message: string): void;
  warn(message: string): void;
  error(message: string): void;
}

type AbortReason = 'lease_lost' | 'shutdown';

class AttemptAborted extends Error {
  constructor(readonly reason: AbortReason) {
    super(`attempt aborted: ${reason}`);
  }
}

/**
 * One worker process. Runs `concurrency` independent slot loops; each loop
 * claims one event at a time from Postgres, executes it while heartbeating its
 * lease, then records the outcome under the lease's fencing token.
 *
 * Framework-free on purpose so tests can run several "workers" in one process.
 */
export class EventProcessor {
  private stopping = false;
  private readonly stopController = new AbortController();
  private readonly inFlight = new Map<string, AbortController>();
  private loops: Promise<void>[] = [];

  constructor(
    private readonly repo: EventsRepository,
    private readonly cfg: ProcessorConfig,
    readonly workerId: string,
    private readonly logger: ProcessorLogger,
  ) {}

  start(): void {
    this.logger.log(
      `worker ${this.workerId} starting: concurrency=${this.cfg.concurrency} lease=${this.cfg.leaseSeconds}s ` +
        `heartbeat=${this.cfg.heartbeatSeconds}s maxAttempts=${this.cfg.maxAttempts}`,
    );
    for (let slot = 0; slot < this.cfg.concurrency; slot++) {
      this.loops.push(this.loop());
    }
  }

  /**
   * Graceful stop: stop claiming, give in-flight attempts `shutdownGraceMs` to
   * finish, then abort them (they record a retryable failure). SIGKILL skips
   * all of this; lease expiry covers that case.
   */
  async stop(): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;
    this.stopController.abort();
    const all = Promise.all(this.loops);
    const timedOut = await Promise.race([
      all.then(() => false),
      new Promise<boolean>((r) => setTimeout(() => r(true), this.cfg.shutdownGraceMs).unref()),
    ]);
    if (timedOut) {
      this.logger.warn(`grace period over, aborting ${this.inFlight.size} in-flight attempt(s)`);
      for (const ac of this.inFlight.values()) ac.abort(new AttemptAborted('shutdown'));
      await all;
    }
    this.logger.log(`worker ${this.workerId} stopped`);
  }

  private async loop(): Promise<void> {
    while (!this.stopping) {
      let claimed = false;
      try {
        claimed = await this.processNext();
      } catch (err) {
        this.logger.error(`poll failed: ${errorMessage(err)}`);
      }
      if (!claimed && !this.stopping) {
        // Jittered idle wait so N slots across M workers do not poll in lockstep.
        const wait = this.cfg.pollIntervalMs * (0.75 + Math.random() * 0.5);
        await abortableSleep(wait, this.stopController.signal).catch(() => undefined);
      }
    }
  }

  /** Claims and fully processes one event. Returns false if nothing was due. */
  async processNext(): Promise<boolean> {
    const [claim] = await this.repo.claim(this.workerId, 1, this.cfg.leaseSeconds, this.cfg.maxAttempts);
    if (!claim) return false;
    await this.process(claim);
    return true;
  }

  async process(claim: ClaimedEvent): Promise<void> {
    const tag = `${claim.eventId}#${claim.attemptNumber}`;
    this.logger.log(`claimed ${tag}`);
    const attempt = new AbortController();
    this.inFlight.set(claim.leaseToken, attempt);
    const stopHeartbeat = this.startHeartbeat(claim, attempt);

    try {
      await runSimulation(parseSimulation(claim.payload?.data?.simulate), claim.attemptNumber, attempt.signal);
      stopHeartbeat();
      const result = await this.repo.completeSuccess(claim);
      if (result === 'completed') this.logger.log(`succeeded ${tag}`);
      else this.logger.warn(`lease lost before commit for ${tag}; result discarded (another worker owns it)`);
    } catch (err) {
      stopHeartbeat();
      const reason = attempt.signal.reason;
      if (reason instanceof AttemptAborted && reason.reason === 'lease_lost') {
        this.logger.warn(`abandoned ${tag}: lease lost`);
        return;
      }
      await this.recordFailure(claim, err, tag);
    } finally {
      stopHeartbeat();
      this.inFlight.delete(claim.leaseToken);
    }
  }

  private async recordFailure(claim: ClaimedEvent, err: unknown, tag: string): Promise<void> {
    const permanent = err instanceof ProcessingError && !err.retryable;
    const message =
      err instanceof AttemptAborted ? 'worker shutting down before the attempt finished' : errorMessage(err);
    const delay = backoffSeconds(
      claim.attemptNumber - claim.budgetStart,
      this.cfg.backoffBaseSeconds,
      this.cfg.backoffMaxSeconds,
    );
    try {
      const res = await this.repo.completeFailure(claim, message, {
        permanent,
        backoffSeconds: delay,
        maxAttempts: this.cfg.maxAttempts,
      });
      if (res.outcome === 'retry_scheduled') {
        this.logger.warn(`failed ${tag}: ${message}; retry in ${delay.toFixed(2)}s`);
      } else if (res.outcome === 'failed') {
        this.logger.warn(`permanently failed ${tag}: ${message}`);
      } else {
        this.logger.warn(`lease lost before recording failure of ${tag}`);
      }
    } catch (dbErr) {
      // The lease will expire and another worker will retry; nothing is lost.
      this.logger.error(`could not record failure of ${tag}: ${errorMessage(dbErr)}`);
    }
  }

  /**
   * Extends the lease every heartbeatSeconds. Aborts the attempt if the lease
   * is gone (someone reclaimed it) or if we cannot confirm it before our own
   * conservative estimate of its expiry (e.g. database unreachable): at that
   * point another worker may legitimately take over, so we must stop.
   */
  private startHeartbeat(claim: ClaimedEvent, attempt: AbortController): () => void {
    const leaseMs = this.cfg.leaseSeconds * 1000;
    let localDeadline = Date.now() + leaseMs;
    let inFlight = false;
    let stopped = false;

    const abort = (why: string) => {
      if (attempt.signal.aborted) return;
      this.logger.warn(`${claim.eventId}#${claim.attemptNumber}: ${why}`);
      attempt.abort(new AttemptAborted('lease_lost'));
    };

    const timer = setInterval(async () => {
      if (stopped) return;
      if (Date.now() >= localDeadline) return abort('lease deadline passed without a confirmed heartbeat');
      if (inFlight) return;
      inFlight = true;
      const sentAt = Date.now();
      try {
        const ok = await this.repo.heartbeat(claim.id, claim.leaseToken, this.cfg.leaseSeconds);
        if (stopped) return;
        if (ok) localDeadline = sentAt + leaseMs;
        else abort('heartbeat rejected: lease no longer ours');
      } catch (err) {
        this.logger.error(`heartbeat error for ${claim.eventId}: ${errorMessage(err)}`);
      } finally {
        inFlight = false;
      }
    }, this.cfg.heartbeatSeconds * 1000);

    return () => {
      stopped = true;
      clearInterval(timer);
    };
  }
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
