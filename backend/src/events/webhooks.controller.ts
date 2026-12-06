import { Body, Controller, HttpCode, Logger, Post } from '@nestjs/common';
import { EventsRepository } from './events.repository';
import { payloadHash } from './payload-hash';
import { WebhookDto } from './webhook.dto';

@Controller('webhooks')
export class WebhooksController {
  private readonly logger = new Logger(WebhooksController.name);

  constructor(private readonly repo: EventsRepository) {}

  /**
   * Persists the event, then acknowledges. The 202 is only sent after the
   * INSERT has committed, so an acknowledged event can never be lost. If the
   * database is down we return 5xx and the sender is expected to redeliver.
   */
  @Post()
  @HttpCode(202)
  async receive(@Body() body: WebhookDto) {
    const result = await this.repo.ingest(body.eventId, body.type, body, payloadHash(body));
    if (!result.inserted) {
      const note = result.samePayload ? 'identical' : 'DIFFERENT payload ignored, first delivery kept';
      this.logger.log(`duplicate delivery of ${body.eventId} (${note})`);
    }
    return {
      eventId: body.eventId,
      accepted: true,
      duplicate: !result.inserted,
      status: result.status,
    };
  }
}
