import {
  type MessageAttributeValue,
  SendMessageBatchCommand,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import type { MessageConverter } from './converter.js';
import { SqsSendBatchError } from './errors.js';
import type { SendBatchFailure, SendOptions, SendResult } from './send.js';

// https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html
const MAX_BATCH_ENTRIES = 10;
const MAX_MESSAGE_BYTES = 1_048_576;
const MAX_BATCH_BYTES = 1_048_576;

// THROTTLING_ERROR_CODES of the SDK retry strategy (@smithy/core, service-error-classification),
// plus the SQS ones; KMS.ThrottlingException is the SQS code of KmsThrottled.
const THROTTLING_CODES = new Set([
  'BandwidthLimitExceeded',
  'EC2ThrottledException',
  'LimitExceededException',
  'PriorRequestNotComplete',
  'ProvisionedThroughputExceededException',
  'RequestLimitExceeded',
  'RequestThrottled',
  'RequestThrottledException',
  'SlowDown',
  'ThrottledException',
  'Throttling',
  'ThrottlingException',
  'TooManyRequestsException',
  'TransactionInProgressException',
  'KmsThrottled',
  'KMS.ThrottlingException',
]);

/** A `ResolvedQueue`; the client is narrowed so tests can pass a fake. */
export interface SendTarget {
  readonly name: string;
  readonly url: string;
  readonly client: Pick<SQSClient, 'send'>;
  readonly converter: MessageConverter;
}

interface PreparedEntry {
  readonly index: number;
  readonly body: string;
  readonly options: SendOptions;
  readonly size: number;
}

export async function sendMessage<T>(
  target: SendTarget,
  payload: T,
  options: SendOptions = {},
): Promise<SendResult> {
  const body = target.converter.serialize(payload);
  const output = await target.client.send(
    new SendMessageCommand({ QueueUrl: target.url, ...messageFields(body, options) }),
  );
  return toSendResult(output.MessageId, output.SequenceNumber);
}

/**
 * Serializes every entry before sending any, then sends requests one after the other.
 * An entry over `MAX_MESSAGE_BYTES` fails without being sent. On a FIFO queue, once an entry
 * of a group fails, the later entries of that group are not sent (`NotSent`), so a retry
 * cannot put them out of order; other groups are still sent.
 */
export async function sendMessageBatch<T>(
  target: SendTarget,
  entries: ReadonlyArray<{ payload: T } & SendOptions>,
): Promise<SendResult[]> {
  const prepared = entries.map(({ payload, ...options }, index): PreparedEntry => {
    const body = target.converter.serialize(payload);
    return { index, body, options, size: messageSize(body, options.messageAttributes) };
  });

  const fifo = target.url.endsWith('.fifo');
  const failedGroups = new Set<string | undefined>();
  const successful: Array<SendResult & { readonly index: number }> = [];
  const failed: SendBatchFailure[] = [];
  const fail = (entry: PreparedEntry, failure: Omit<SendBatchFailure, 'index'>) => {
    failed.push({ index: entry.index, ...failure });
    if (fifo) {
      failedGroups.add(entry.options.groupId);
    }
  };

  let request: PreparedEntry[] = [];
  let requestBytes = 0;
  const flush = async () => {
    if (request.length === 0) {
      return;
    }
    const batch = request;
    request = [];
    requestBytes = 0;
    try {
      const output = await target.client.send(
        new SendMessageBatchCommand({
          QueueUrl: target.url,
          Entries: batch.map(({ index, body, options }) => ({
            Id: String(index),
            ...messageFields(body, options),
          })),
        }),
      );
      for (const entry of output.Successful ?? []) {
        successful.push({
          index: Number(entry.Id),
          ...toSendResult(entry.MessageId, entry.SequenceNumber),
        });
      }
      for (const entry of output.Failed ?? []) {
        const sent = batch.find(({ index }) => index === Number(entry.Id));
        if (sent) {
          fail(sent, {
            code: entry.Code ?? 'Unknown',
            message: entry.Message,
            senderFault: (entry.SenderFault ?? false) && !THROTTLING_CODES.has(entry.Code ?? ''),
          });
        }
      }
    } catch (error) {
      for (const entry of batch) {
        fail(entry, {
          code: error instanceof Error ? error.name : 'Error',
          message: error instanceof Error ? error.message : String(error),
          senderFault: isSenderFault(error),
        });
      }
    }
  };

  for (const entry of prepared) {
    const fits = request.length < MAX_BATCH_ENTRIES && requestBytes + entry.size <= MAX_BATCH_BYTES;
    if (!fits && entry.size <= MAX_MESSAGE_BYTES) {
      await flush();
    }
    if (fifo && failedGroups.has(entry.options.groupId)) {
      fail(entry, {
        code: 'NotSent',
        message: `An earlier entry of group "${entry.options.groupId}" failed`,
        senderFault: false,
      });
    } else if (entry.size > MAX_MESSAGE_BYTES) {
      fail(entry, {
        code: 'MessageTooLong',
        message: `Message is ${entry.size} bytes; SQS accepts at most ${MAX_MESSAGE_BYTES}`,
        senderFault: true,
      });
    } else {
      request.push(entry);
      requestBytes += entry.size;
    }
  }
  await flush();

  successful.sort(byIndex);
  if (failed.length > 0) {
    throw new SqsSendBatchError(
      `${failed.length} of ${entries.length} entries were not sent to SQS queue "${target.name}"`,
      successful,
      failed.sort(byIndex),
    );
  }
  return successful.map(({ index: _index, ...result }) => result);
}

function messageFields(body: string, options: SendOptions) {
  return {
    MessageBody: body,
    DelaySeconds: options.delaySeconds,
    MessageGroupId: options.groupId,
    MessageDeduplicationId: options.deduplicationId,
    MessageAttributes: options.messageAttributes,
  };
}

function toSendResult(messageId: string | undefined, sequenceNumber: string | undefined) {
  const result: SendResult = { messageId: messageId ?? '' };
  return sequenceNumber === undefined ? result : { ...result, sequenceNumber };
}

// Attribute name, type and value count toward the size limit:
// https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-metadata.html
function messageSize(
  body: string,
  attributes: Readonly<Record<string, MessageAttributeValue>> = {},
): number {
  let size = Buffer.byteLength(body);
  for (const [name, value] of Object.entries(attributes)) {
    size +=
      Buffer.byteLength(name) +
      Buffer.byteLength(value.DataType ?? '') +
      Buffer.byteLength(value.StringValue ?? '') +
      (value.BinaryValue?.byteLength ?? 0);
  }
  return size;
}

// AWS SDK errors carry `$fault`; anything else (network, timeout) is not the sender's fault.
// The SDK marks throttling as a client fault, but a retry can succeed.
function isSenderFault(error: unknown): boolean {
  const sdkError = error as {
    name?: unknown;
    $fault?: unknown;
    $retryable?: unknown;
    $metadata?: { httpStatusCode?: unknown };
  } | null;
  const retryable =
    sdkError?.$retryable !== undefined ||
    sdkError?.$metadata?.httpStatusCode === 429 ||
    (typeof sdkError?.name === 'string' && THROTTLING_CODES.has(sdkError.name));
  return sdkError?.$fault === 'client' && !retryable;
}

function byIndex(a: { index: number }, b: { index: number }): number {
  return a.index - b.index;
}
