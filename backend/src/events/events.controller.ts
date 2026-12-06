import {
  BadRequestException,
  ConflictException,
  Controller,
  Get,
  HttpCode,
  NotFoundException,
  Param,
  Post,
  Query,
} from '@nestjs/common';
import { EventsRepository } from './events.repository';
import { EVENT_STATUSES, EventStatus } from './events.types';

/**
 * Read and operations endpoints used by the ops page and the demo scripts.
 * Unauthenticated by design (auth is out of scope for the assessment).
 */
@Controller()
export class EventsController {
  constructor(private readonly repo: EventsRepository) {}

  /** Latest events (newest first) with attempt history; optional ?status= filter. */
  @Get('events')
  async list(@Query('status') status?: string, @Query('limit') limit?: string) {
    if (status && !EVENT_STATUSES.includes(status as EventStatus)) {
      throw new BadRequestException(`status must be one of ${EVENT_STATUSES.join(', ')}`);
    }
    const n = limit === undefined ? 200 : Number(limit);
    if (!Number.isInteger(n) || n < 1 || n > 1000) throw new BadRequestException('limit must be 1..1000');
    return this.repo.listEvents({ status: status as EventStatus | undefined, limit: n });
  }

  @Get('events/:eventId')
  async get(@Param('eventId') eventId: string) {
    const event = await this.repo.getEvent(eventId);
    if (!event) throw new NotFoundException(`event ${eventId} not found`);
    return event;
  }

  /** Manual retry of a permanently failed event: fresh budget, attempt numbers continue. */
  @Post('events/:eventId/retry')
  @HttpCode(202)
  async retry(@Param('eventId') eventId: string) {
    const res = await this.repo.manualRetry(eventId);
    if (res.outcome === 'not_found') throw new NotFoundException(`event ${eventId} not found`);
    if (res.outcome === 'not_failed') {
      throw new ConflictException(`only failed events can be retried; ${eventId} is ${res.status}`);
    }
    return res.event;
  }

  /** Raw business rows, so duplicate protection can be verified without psql. */
  @Get('processed-orders')
  processedOrders(@Query('eventId') eventId?: string) {
    return this.repo.processedOrders(eventId);
  }

  /** Aggregate counters: events by status, processed_orders rows, duplicates, in-flight per worker. */
  @Get('stats')
  stats() {
    return this.repo.stats();
  }

  /** Liveness plus database connectivity. */
  @Get('health')
  async health() {
    await this.repo.ping();
    return { ok: true };
  }
}
