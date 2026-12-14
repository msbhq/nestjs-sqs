import { randomUUID } from 'node:crypto';
import { Inject, Injectable } from '@nestjs/common';
import type { MessageConverter } from '../core/converter.js';
import { SqsConfigurationError } from '../core/errors.js';
import { defaultConverter } from '../core/queue-registry.js';
import type { SendOptions, SendResult } from '../core/send.js';
import type { SqsTemplate } from '../nest/sqs-template.js';
import type { SqsTestingModuleOptions } from './sqs-testing.module.js';
import { SQS_TESTING_OPTIONS } from './tokens.js';

/** A message recorded by the testing `SqsTemplate`. */
export interface SentMessage {
  /** The value given to `send` or `sendBatch`. */
  readonly payload: unknown;
  /** The body the queue's converter produced. */
  readonly body: string;
  /** The send options. */
  readonly options: SendOptions;
}

/** Records sent messages instead of calling SQS, after the same queue check and serialization. */
@Injectable()
export class InMemorySqsTemplate implements Pick<SqsTemplate, 'send' | 'sendBatch'> {
  private readonly messages = new Map<string, SentMessage[]>();

  constructor(@Inject(SQS_TESTING_OPTIONS) private readonly options: SqsTestingModuleOptions) {}

  async send<T>(queue: string, payload: T, options: SendOptions = {}): Promise<SendResult> {
    const converter = this.converterOf(queue);
    this.record(queue, [{ payload, body: converter.serialize(payload), options }]);
    return { messageId: randomUUID() };
  }

  async sendBatch<T>(
    queue: string,
    entries: ReadonlyArray<{ payload: T } & SendOptions>,
  ): Promise<SendResult[]> {
    const converter = this.converterOf(queue);
    const messages = entries.map(({ payload, ...options }) => ({
      payload,
      body: converter.serialize(payload),
      options,
    }));
    this.record(queue, messages);
    return messages.map(() => ({ messageId: randomUUID() }));
  }

  sent(queue: string): ReadonlyArray<SentMessage> {
    return [...(this.messages.get(queue) ?? [])];
  }

  clear(): void {
    this.messages.clear();
  }

  converterOf(queue: string): MessageConverter {
    const { queues } = this.options;
    if (queues === undefined) {
      return defaultConverter;
    }
    const known = Object.hasOwn(queues, queue) ? queues[queue] : undefined;
    if (!known) {
      throw new SqsConfigurationError(`Unknown SQS queue "${queue}"`);
    }
    return known.converter ?? defaultConverter;
  }

  private record(queue: string, messages: ReadonlyArray<SentMessage>): void {
    this.messages.set(queue, [...(this.messages.get(queue) ?? []), ...messages]);
  }
}
