import { randomUUID } from 'node:crypto';
import type { Message } from '@aws-sdk/client-sqs';
import { Inject, Injectable } from '@nestjs/common';
import type { SqsMessage } from '../core/message.js';
import { InMemorySqsTemplate, type SentMessage } from './in-memory-sqs-template.js';
import { SqsTestDispatchers } from './sqs-test-dispatchers.js';

/** Fields of a delivered `SqsMessage` a test may set. */
export type SqsDeliveryOverrides = Partial<
  Pick<
    SqsMessage,
    'id' | 'receiveCount' | 'sentAt' | 'groupId' | 'deduplicationId' | 'messageAttributes'
  >
>;

/** Inspects sent messages and delivers messages to listeners, in tests. */
@Injectable()
export class SqsTestHarness {
  constructor(
    @Inject(InMemorySqsTemplate) private readonly template: InMemorySqsTemplate,
    @Inject(SqsTestDispatchers) private readonly dispatchers: SqsTestDispatchers,
  ) {}

  /**
   * @param queue Logical queue name.
   * @returns Messages sent to the queue through `SqsTemplate`, oldest first, with their serialized body.
   */
  sent(queue: string): ReadonlyArray<SentMessage> {
    return this.template.sent(queue);
  }

  /**
   * Runs the real dispatch path: conversion, `@SqsListener`, `@OnSqsError` handlers.
   * The body is serialized with the queue's converter first. Nothing is sent, polled or deleted.
   *
   * @param queue Logical queue name.
   * @param body Message payload.
   * @param overrides Message fields to set, such as `receiveCount` or `groupId`. Default: a new ID,
   * `receiveCount` 1, `sentAt` now.
   * @returns Resolves when the listener finishes.
   * @throws SqsConfigurationError If the queue is unknown (when `SqsTestingModule` lists queues) or has no listener.
   * @throws SqsMessageConversionError If the body cannot be serialized; the listener is not called.
   * @throws The listener's or the converter's error, after the error handlers ran.
   */
  async deliver<T>(queue: string, body: T, overrides: SqsDeliveryOverrides = {}): Promise<void> {
    const rawBody = this.template.converterOf(queue).serialize(body);
    const dispatcher = this.dispatchers.get(queue);
    const result = await dispatcher.dispatch(toAwsMessage(rawBody, overrides));
    if (!result.ok) {
      throw result.error;
    }
  }

  /** Forgets all sent messages. */
  clear(): void {
    this.template.clear();
  }
}

// The system attributes toSqsMessage reads, as a receive with MessageSystemAttributeNames: All returns them.
function toAwsMessage(body: string, overrides: SqsDeliveryOverrides): Message {
  const { id = randomUUID(), receiveCount = 1, sentAt = new Date() } = overrides;
  const { groupId, deduplicationId, messageAttributes } = overrides;
  return {
    MessageId: id,
    ReceiptHandle: `test-receipt-${id}`,
    Body: body,
    Attributes: {
      ApproximateReceiveCount: String(receiveCount),
      SentTimestamp: String(sentAt.getTime()),
      ...(groupId !== undefined && { MessageGroupId: groupId }),
      ...(deduplicationId !== undefined && { MessageDeduplicationId: deduplicationId }),
    },
    ...(messageAttributes !== undefined && { MessageAttributes: messageAttributes }),
  };
}
