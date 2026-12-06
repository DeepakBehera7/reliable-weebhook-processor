import { Pool } from 'pg';
import { loadConfig } from '../config';
import { migrate } from './migrate';

async function main(): Promise<void> {
  const { databaseUrl } = loadConfig();
  const pool = new Pool({ connectionString: databaseUrl });
  try {
    await migrate(pool, (msg) => console.log(msg));
    console.log('migrations up to date');
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error('migration failed', err);
  process.exit(1);
});
