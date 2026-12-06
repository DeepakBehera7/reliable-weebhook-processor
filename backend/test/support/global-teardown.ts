import { rmSync } from 'node:fs';

/** Stops the embedded PostgreSQL started by global-setup.ts (no-op with TEST_DATABASE_URL). */
export default async function globalTeardown(): Promise<void> {
  const pg = (globalThis as any).__EMBEDDED_PG__;
  const dir: string | undefined = (globalThis as any).__EMBEDDED_PG_DIR__;
  if (!pg) return;
  try {
    await pg.stop();
  } catch (err) {
    console.warn(`embedded postgres stop: ${(err as Error).message}`);
  }
  if (dir) {
    try {
      // Windows can keep files locked briefly after the server exits; retry, then give up.
      // The directory is in the OS temp dir, so leaving it behind is harmless.
      rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
    } catch (err) {
      console.warn(`embedded postgres cleanup: ${(err as Error).message}`);
    }
  }
}
