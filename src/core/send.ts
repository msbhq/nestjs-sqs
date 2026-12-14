import type { MessageAttributeValue } from '@aws-sdk/client-sqs';

/** Options of one sent message. */
export interface SendOptions {
  /** Delay before the message becomes visible, 0–900 seconds. Default: the queue's delay. Not allowed on FIFO queues. */
  readonly delaySeconds?: number;
  /** Message group ID. Required on FIFO queues. */
  readonly groupId?: string;
  /** Deduplication ID. FIFO queues only; optional with content-based deduplication. */
  readonly deduplicationId?: string;
  /** SQS message attributes. */
  readonly messageAttributes?: Readonly<Record<string, MessageAttributeValue>>;
}

/** Result of one sent message. */
export interface SendResult {
  /** SQS message ID. */
  readonly messageId: string;
  /** Sequence number. FIFO queues only. */
  readonly sequenceNumber?: string;
}

/** An entry of `SqsTemplate.sendBatch` that was not sent. */
export interface SendBatchFailure {
  /** Index of the entry in the input. */
  readonly index: number;
  /**
   * SQS error code; the error name when the whole request failed;
   * `MessageTooLong` when the entry exceeds the SQS message size limit and was not sent;
   * `NotSent` on a FIFO queue when an earlier entry of the same group failed.
   */
  readonly code: string;
  /** Error message, if any. */
  readonly message?: string;
  /** `true` when the entry itself is invalid and a retry will fail again; `false` on throttling. */
  readonly senderFault: boolean;
}
