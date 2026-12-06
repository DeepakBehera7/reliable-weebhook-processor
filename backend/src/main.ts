import 'reflect-metadata';
import { ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { loadConfig } from './config';
import { createLogger } from './logger';

async function bootstrap(): Promise<void> {
  const cfg = loadConfig();
  const app = await NestFactory.create(AppModule, { logger: createLogger() });
  app.enableCors(); // the ops page calls the API from the browser
  // Validate the envelope but keep the body exactly as sent (no whitelist/transform),
  // because the stored payload must be what the sender delivered.
  app.useGlobalPipes(new ValidationPipe({ whitelist: false, transform: false }));
  app.enableShutdownHooks();
  await app.listen(cfg.port, '0.0.0.0');
}

void bootstrap();
