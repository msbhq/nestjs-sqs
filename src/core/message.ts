import type { Message, MessageAttributeValue } from '@aws-sdk/client-sqs';

/** A received message, passed to `@SqsListener` methods. */
export interface SqsMessage<T = unknown> {
  /** SQS message ID. */
  readonly id: string;
  /** Body converted by the queue's `MessageConverter`. */
  readonly body: T;
  /** Body as received. */
  readonly rawBody: string;
  /** Logical queue name, as a key of `SqsModuleOptions.queues`. */
  readonly queue: string;
  /** Number of receives, 1 on the first delivery (`ApproximateReceiveCount`). */
  readonly receiveCount: number;
  /** Time the message was sent (`SentTimestamp`). */
  readonly sentAt: Date;
  /** Message group ID. FIFO queues only. */
  readonly groupId?: string;
  /** Deduplication ID. FIFO queues only. */
  readonly deduplicationId?: string;
  /** SQS message attributes. */
  readonly messageAttributes: Readonly<Record<string, MessageAttributeValue>>;
  /** The AWS SDK message. */
  readonly raw: Message;
}

export function toSqsMessage<T>(queue: string, raw: Message, body: T): SqsMessage<T> {
  const attributes = raw.Attributes ?? {};
  const receiveCount = Number(attributes.ApproximateReceiveCount);
  const sentTimestamp = Number(attributes.SentTimestamp);
  return {
    id: raw.MessageId ?? '',
    body,
    rawBody: raw.Body ?? '',
    queue,
    receiveCount: Number.isInteger(receiveCount) && receiveCount > 0 ? receiveCount : 1,
    // Only missing when the receive did not ask for system attributes.
    sentAt:
      Number.isFinite(sentTimestamp) && sentTimestamp > 0 ? new Date(sentTimestamp) : new Date(),
    groupId: attributes.MessageGroupId,
    deduplicationId: attributes.MessageDeduplicationId,
    messageAttributes: raw.MessageAttributes ?? {},
    raw,
  };
}
