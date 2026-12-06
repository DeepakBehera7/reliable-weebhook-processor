import { IsNotEmpty, IsObject, IsString, MaxLength } from 'class-validator';

/**
 * Only the envelope is validated; `data` is free-form by design (complicated
 * event schemas are out of scope). The stored payload is the body as received.
 */
export class WebhookDto {
  @IsString()
  @IsNotEmpty()
  @MaxLength(255)
  eventId!: string;

  @IsString()
  @IsNotEmpty()
  @MaxLength(255)
  type!: string;

  @IsObject()
  data!: Record<string, unknown>;
}
