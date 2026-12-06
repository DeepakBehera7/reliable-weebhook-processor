export default async function globalTeardown(): Promise<void> {
  const pg = (globalThis as any).__EMBEDDED_PG__;
  if (!pg) return;
  try {
    await pg.stop();
  } catch (err) {
    // On Windows the data dir can still be locked for a moment after shutdown;
    // it lives in the OS temp dir, so leaving it behind is harmless.
    console.warn(`embedded postgres cleanup: ${(err as Error).message}`);
  }
}
