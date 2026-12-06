import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import { Pool } from 'pg';
import { loadConfig } from '../config';

/** Injection token for the shared pg.Pool (one pool per process). */
export const PG_POOL = Symbol('PG_POOL');

@Global()
@Module({
  providers: [
    {
      provide: PG_POOL,
      useFactory: () => {
        const { databaseUrl } = loadConfig();
        return new Pool({
          connectionString: databaseUrl,
          // A worker uses at most ~2 connections per slot at once (a heartbeat
          // alongside a claim/complete), so 20 covers WORKER_CONCURRENCY=10.
          max: Number(process.env.PG_POOL_MAX ?? 20),
        });
      },
    },
  ],
  exports: [PG_POOL],
})
export class DatabaseModule implements OnApplicationShutdown {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
  }
}
