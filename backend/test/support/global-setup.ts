import { createServer } from 'node:net';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

/**
 * Tests run against a real PostgreSQL: concurrency guarantees (SKIP LOCKED,
 * unique constraints, row locks) cannot be tested against a mock.
 *
 * - If TEST_DATABASE_URL is set, it is used as-is (e.g. the docker compose
 *   postgres on localhost:5433). Tables in it are TRUNCATED by the tests.
 * - Otherwise a throwaway PostgreSQL is started via `embedded-postgres`
 *   (downloads binaries as an npm package; no Docker needed).
 */
export default async function globalSetup(): Promise<void> {
  if (process.env.TEST_DATABASE_URL) return;

  // embedded-postgres is ESM-only; import it natively, bypassing CJS transpilation.
  const dynamicImport = new Function('s', 'return import(s)') as (s: string) => Promise<any>;
  const { default: EmbeddedPostgres } = await dynamicImport('embedded-postgres');

  const port = await freePort();
  const pg = new EmbeddedPostgres({
    databaseDir: mkdtempSync(join(tmpdir(), 'wp-test-pg-')),
    port,
    user: 'postgres',
    password: 'postgres',
    persistent: false,
    onLog: () => undefined,
    onError: () => undefined,
  });
  await pg.initialise();
  await pg.start();
  await pg.createDatabase('webhooks_test');
  (globalThis as any).__EMBEDDED_PG__ = pg;
  process.env.TEST_DATABASE_URL = `postgres://postgres:postgres@127.0.0.1:${port}/webhooks_test`;
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address() as { port: number };
      srv.close(() => resolve(port));
    });
  });
}
