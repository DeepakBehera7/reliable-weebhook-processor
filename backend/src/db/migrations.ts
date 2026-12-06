/**
 * Schema migrations, kept as SQL strings so they ship inside the compiled
 * bundle with no asset copying. Append new entries; never edit applied ones.
 */
export interface Migration {
  id: string;
  sql: string;
}

export const migrations: Migration[] = [
  {
    id: '001_init',
    sql: `
      -- One row per distinct webhook (eventId). This table is also the job queue:
      -- persisting the event *is* enqueueing it, so there is no dual write.
      CREATE TABLE webhook_events (
        id               bigserial PRIMARY KEY,
        event_id         text        NOT NULL UNIQUE,
        type             text        NOT NULL,
        payload          jsonb       NOT NULL,           -- first delivery wins, never overwritten
        payload_hash     text        NOT NULL,           -- sha256 of canonical JSON, to spot conflicting redeliveries
        status           text        NOT NULL DEFAULT 'pending'
                         CHECK (status IN ('pending', 'processing', 'succeeded', 'failed')),
        attempt_count    integer     NOT NULL DEFAULT 0, -- total attempts ever started; never reset
        budget_start     integer     NOT NULL DEFAULT 0, -- attempt_count when the current retry budget began
        next_attempt_at  timestamptz NOT NULL DEFAULT now(),
        locked_by        text,                           -- worker id holding the lease
        lease_token      uuid,                           -- fencing token, regenerated on every claim
        lease_expires_at timestamptz,
        last_error       text,
        delivery_count   integer     NOT NULL DEFAULT 1, -- how many times the sender delivered this eventId
        conflicting_deliveries integer NOT NULL DEFAULT 0, -- redeliveries whose payload differed (ignored)
        received_at      timestamptz NOT NULL DEFAULT now(),
        updated_at       timestamptz NOT NULL DEFAULT now(),
        completed_at     timestamptz,
        CONSTRAINT lease_consistent CHECK (
          (status = 'processing') = (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND locked_by IS NOT NULL)
        )
      );

      -- Claim query paths: due pending work, and expired leases.
      CREATE INDEX webhook_events_due_idx     ON webhook_events (next_attempt_at) WHERE status = 'pending';
      CREATE INDEX webhook_events_lease_idx   ON webhook_events (lease_expires_at) WHERE status = 'processing';
      CREATE INDEX webhook_events_recent_idx  ON webhook_events (received_at DESC);

      -- The record of real work done. UNIQUE(event_id) is the last line of
      -- defence against double processing, independent of any worker logic.
      CREATE TABLE processed_orders (
        id           bigserial   PRIMARY KEY,
        order_id     text,
        event_id     text        NOT NULL UNIQUE REFERENCES webhook_events (event_id),
        processed_at timestamptz NOT NULL DEFAULT now()
      );

      -- Every processing attempt, including ones abandoned by crashed workers.
      CREATE TABLE event_attempts (
        id             bigserial   PRIMARY KEY,
        event_id       text        NOT NULL REFERENCES webhook_events (event_id),
        attempt_number integer     NOT NULL,
        worker_id      text        NOT NULL,
        lease_token    uuid        NOT NULL UNIQUE,
        started_at     timestamptz NOT NULL DEFAULT now(),
        finished_at    timestamptz,
        result         text        NOT NULL DEFAULT 'running'
                       CHECK (result IN ('running', 'succeeded', 'failed', 'lease_expired')),
        error          text,
        UNIQUE (event_id, attempt_number)
      );
    `,
  },
];
