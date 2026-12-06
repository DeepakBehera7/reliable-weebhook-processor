import {
  BeforeApplicationShutdown,
  Injectable,
  Logger,
  Module,
  OnApplicationBootstrap,
} from '@nestjs/common';
import { loadConfig, makeWorkerId } from './config';
import { DatabaseModule } from './db/database.module';
import { EventsRepository } from './events/events.repository';
import { EventProcessor } from './processing/event-processor';

/**
 * Adapts the framework-free EventProcessor to Nest's lifecycle: start the slot
 * loops once the app is up, stop them gracefully on SIGTERM/SIGINT.
 */
@Injectable()
export class WorkerService implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly processor: EventProcessor;

  constructor(repo: EventsRepository) {
    const cfg = loadConfig();
    const workerId = makeWorkerId(cfg.workerName);
    this.processor = new EventProcessor(repo, cfg, workerId, new Logger(workerId));
  }

  onApplicationBootstrap(): void {
    this.processor.start();
  }

  // Runs before the pg pool is closed (onApplicationShutdown), so in-flight
  // attempts can still record their outcome.
  async beforeApplicationShutdown(): Promise<void> {
    await this.processor.stop();
  }
}

@Module({
  imports: [DatabaseModule],
  providers: [EventsRepository, WorkerService],
})
export class WorkerModule {}
