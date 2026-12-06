import { ConsoleLogger } from '@nestjs/common';

export function createLogger(): ConsoleLogger {
  return new ConsoleLogger({ json: process.env.LOG_FORMAT === 'json', colors: process.env.LOG_FORMAT !== 'json' });
}
