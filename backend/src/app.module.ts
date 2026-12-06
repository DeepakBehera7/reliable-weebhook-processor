import { Module } from '@nestjs/common';
import { DatabaseModule } from './db/database.module';
import { EventsController } from './events/events.controller';
import { EventsRepository } from './events/events.repository';
import { WebhooksController } from './events/webhooks.controller';

@Module({
  imports: [DatabaseModule],
  controllers: [WebhooksController, EventsController],
  providers: [EventsRepository],
})
export class AppModule {}
