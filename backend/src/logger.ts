import { ConsoleLogger } from '@nestjs/common';

/** Nest's console logger; set LOG_FORMAT=json for structured logs (one JSON object per line). */
export function createLogger(): ConsoleLogger {
  return new ConsoleLogger({ json: process.env.LOG_FORMAT === 'json', colors: process.env.LOG_FORMAT !== 'json' });
}
