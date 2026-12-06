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

/**
 * Why an in-flight attempt was cancelled:
 *  - lease_lost: someone else may own the event now, so we must not write anything
 *  - shutdown:   we still own it, so we record a retryable failure and release it
 */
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
  /** Aborted on stop() so idle slots wake up immediately instead of finishing their sleep. */
  private readonly stopController = new AbortController();
  /** In-flight attempts keyed by lease token, so stop() can abort them after the grace period. */
  private readonly inFlight = new Map<string, AbortController>();
  /** One promise per slot loop; they resolve when the loop exits. */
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

  /**
   * One slot: claim -> process -> repeat. When the queue is empty it sleeps for
   * the poll interval; when there is work it goes straight back for more.
   * Errors (e.g. database briefly down) are logged and the loop keeps going.
   */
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

  /**
   * Executes one claimed attempt and records its outcome. Never throws: every
   * path ends either in a fenced DB write or in deliberately writing nothing
   * (lease lost), in which case lease expiry hands the event to another worker.
   */
  async process(claim: ClaimedEvent): Promise<void> {
    const tag = `${claim.eventId}#${claim.attemptNumber}`;
    this.logger.log(`claimed ${tag}`);
    const attempt = new AbortController();
    this.inFlight.set(claim.leaseToken, attempt);
    const stopHeartbeat = this.startHeartbeat(claim, attempt);

    try {
      // The "business work". It runs outside any DB transaction, so a slow:N
      // attempt does not hold a connection or row lock for N seconds.
      await runSimulation(parseSimulation(claim.payload?.data?.simulate), claim.attemptNumber, attempt.signal);
      // Stop heartbeating before committing: from here the fenced UPDATE in
      // completeSuccess decides ownership, and a late heartbeat adds nothing.
      stopHeartbeat();
      const result = await this.repo.completeSuccess(claim);
      if (result === 'completed') this.logger.log(`succeeded ${tag}`);
      else this.logger.warn(`lease lost before commit for ${tag}; result discarded (another worker owns it)`);
    } catch (err) {
      stopHeartbeat();
      const reason = attempt.signal.reason;
      // Lease lost: another worker may already be running this event. Writing a
      // failure would be rejected by fencing anyway; the reclaimer has already
      // closed our attempt row as lease_expired.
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
    // Only errors we explicitly mark non-retryable (e.g. invalid simulate value)
    // skip retries. Unknown errors are assumed transient: retrying a bug costs a
    // few attempts, while giving up on a transient error would lose the event.
    const permanent = err instanceof ProcessingError && !err.retryable;
    const message =
      err instanceof AttemptAborted ? 'worker shutting down before the attempt finished' : errorMessage(err);
    // Backoff is based on the attempt number within the current budget, so a
    // manually retried event starts with short delays again.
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
    // Our own pessimistic view of when the lease runs out. Measured from when a
    // heartbeat was *sent* (not answered), so it can only be earlier than the
    // database's real expiry, never later.
    let localDeadline = Date.now() + leaseMs;
    let inFlight = false; // skip a tick if the previous heartbeat query is still running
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
