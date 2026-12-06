import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { createLogger } from './logger';
import { WorkerModule } from './worker.module';

/** Worker entrypoint: no HTTP server, just the processing loops. */
async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext(WorkerModule, { logger: createLogger() });
  app.enableShutdownHooks(['SIGTERM', 'SIGINT']);
}

void bootstrap();
