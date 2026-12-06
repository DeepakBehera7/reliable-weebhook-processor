export type EventStatus = 'pending' | 'processing' | 'succeeded' | 'failed';
export const EVENT_STATUSES: EventStatus[] = ['pending', 'processing', 'succeeded', 'failed'];

export type AttemptResult = 'running' | 'succeeded' | 'failed' | 'lease_expired';

/** What a worker holds while it owns an event. leaseToken is the fencing token. */
export interface ClaimedEvent {
  id: string;
  eventId: string;
  type: string;
  payload: any;
  /** Global attempt number (never reset); used by fail_then_succeed:N. */
  attemptNumber: number;
  /** attempt_count at the start of the current retry budget. */
  budgetStart: number;
  leaseToken: string;
}

export interface AttemptView {
  attemptNumber: number;
  workerId: string;
  startedAt: string;
  finishedAt: string | null;
  result: AttemptResult;
  error: string | null;
}

export interface EventView {
  eventId: string;
  type: string;
  status: EventStatus;
  payload: unknown;
  attemptCount: number;
  attemptsInCurrentBudget: number;
  nextAttemptAt: Date | null;
  lockedBy: string | null;
  leaseExpiresAt: Date | null;
  lastError: string | null;
  deliveryCount: number;
  conflictingDeliveries: number;
  receivedAt: Date;
  updatedAt: Date;
  completedAt: Date | null;
  processedOrder: { orderId: string | null; processedAt: Date } | null;
  attempts: AttemptView[];
}

export interface StatsView {
  events: number;
  deliveries: number;
  byStatus: Record<EventStatus, number>;
  processedOrders: number;
  eventsWithDuplicateOrders: number;
  expiredLeases: number;
  inFlightByWorker: Record<string, number>;
  attempts: number;
}
