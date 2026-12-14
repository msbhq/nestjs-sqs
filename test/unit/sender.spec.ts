import {
  KmsThrottled,
  RequestThrottled,
  type SendMessageBatchCommandInput,
  type SendMessageBatchCommandOutput,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { describe, expect, it, vi } from 'vitest';
import { type SendTarget, sendMessage, sendMessageBatch } from '../../src/core/sender.js';
import {
  JsonMessageConverter,
  type SendBatchFailure,
  SqsMessageConversionError,
  SqsSendBatchError,
} from '../../src/index.js';

const MiB = 1_048_576;

type BatchHandler = (
  input: SendMessageBatchCommandInput,
) => Partial<SendMessageBatchCommandOutput> | Promise<Partial<SendMessageBatchCommandOutput>>;

/** Answers every entry as sent, with its index as message ID. */
const allSent: BatchHandler = ({ Entries = [] }) => ({
  Successful: Entries.map(({ Id }) => ({ Id, MessageId: `m-${Id}`, MD5OfMessageBody: '' })),
});

function target(send: (command: { input: unknown }) => unknown): SendTarget {
  return {
    name: 'orders',
    url: 'https://sqs/orders',
    client: { send: vi.fn(send) } as unknown as Pick<SQSClient, 'send'>,
    converter: new JsonMessageConverter(),
  };
}

function batchTarget(handler: BatchHandler = allSent): {
  queue: SendTarget;
  requests: SendMessageBatchCommandInput[];
} {
  const requests: SendMessageBatchCommandInput[] = [];
  const queue = target(async ({ input }) => {
    requests.push(input as SendMessageBatchCommandInput);
    return handler(input as SendMessageBatchCommandInput);
  });
  return { queue, requests };
}

const entryIds = (requests: SendMessageBatchCommandInput[]) =>
  requests.map((request) => request.Entries?.map(({ Id }) => Id));

async function batchError(promise: Promise<unknown>): Promise<SqsSendBatchError> {
  const error = await promise.then(
    () => undefined,
    (reason: unknown) => reason,
  );
  expect(error).toBeInstanceOf(SqsSendBatchError);
  return error as SqsSendBatchError;
}

describe('sendMessage', () => {
  it('serializes the payload and sends it with its options', async () => {
    const attributes = { kind: { DataType: 'String', StringValue: 'sms' } };
    let command: unknown;
    const queue = target((sent) => {
      command = sent;
      return { MessageId: 'm-1', SequenceNumber: '42' };
    });

    const result = await sendMessage(
      queue,
      { id: 1 },
      { delaySeconds: 5, groupId: 'g', deduplicationId: 'd', messageAttributes: attributes },
    );

    expect(result).toStrictEqual({ messageId: 'm-1', sequenceNumber: '42' });
    expect(command).toBeInstanceOf(SendMessageCommand);
    expect((command as SendMessageCommand).input).toEqual({
      QueueUrl: 'https://sqs/orders',
      MessageBody: '{"id":1}',
      DelaySeconds: 5,
      MessageGroupId: 'g',
      MessageDeduplicationId: 'd',
      MessageAttributes: attributes,
    });
  });

  it('omits the sequence number on standard queues', async () => {
    const queue = target(() => ({ MessageId: 'm-1' }));

    expect(await sendMessage(queue, 'text')).toStrictEqual({ messageId: 'm-1' });
  });

  it('sends nothing when the payload cannot be serialized', async () => {
    const queue = target(() => ({}));

    await expect(sendMessage(queue, 1n)).rejects.toThrow(SqsMessageConversionError);
    expect(queue.client.send).not.toHaveBeenCalled();
  });
});

describe('sendMessageBatch', () => {
  it('returns [] without calling SQS for no entries', async () => {
    const { queue } = batchTarget();

    expect(await sendMessageBatch(queue, [])).toEqual([]);
    expect(queue.client.send).not.toHaveBeenCalled();
  });

  it('sends entries with their options, indexed by position', async () => {
    const { queue, requests } = batchTarget();

    const results = await sendMessageBatch(queue, [
      { payload: { id: 1 } },
      { payload: { id: 2 }, delaySeconds: 60, groupId: 'g', deduplicationId: 'd' },
    ]);

    expect(results).toStrictEqual([{ messageId: 'm-0' }, { messageId: 'm-1' }]);
    expect(requests).toEqual([
      {
        QueueUrl: 'https://sqs/orders',
        Entries: [
          { Id: '0', MessageBody: '{"id":1}' },
          {
            Id: '1',
            MessageBody: '{"id":2}',
            DelaySeconds: 60,
            MessageGroupId: 'g',
            MessageDeduplicationId: 'd',
          },
        ],
      },
    ]);
  });

  it('splits 25 entries into requests of 10, 10 and 5, and returns results in input order', async () => {
    // SQS may list results in any order.
    const { queue, requests } = batchTarget(async (input) => {
      const output = await allSent(input);
      return { Successful: output.Successful?.toReversed() };
    });
    const entries = Array.from({ length: 25 }, (_, id) => ({ payload: { id } }));

    const results = await sendMessageBatch(queue, entries);

    expect(requests.map(({ Entries }) => Entries?.length)).toEqual([10, 10, 5]);
    expect(results.map(({ messageId }) => messageId)).toEqual(entries.map((_, i) => `m-${i}`));
  });

  it('starts a new request before the total payload exceeds 1 MiB, attributes included', async () => {
    const { queue, requests } = batchTarget();
    const quarter = 'x'.repeat(MiB / 4);
    const attribute = { a: { DataType: 'String', StringValue: 'v' } }; // 1 + 6 + 1 bytes

    await sendMessageBatch(queue, [
      { payload: quarter },
      { payload: quarter },
      { payload: quarter },
      { payload: quarter.slice(8), messageAttributes: attribute }, // exactly 1 MiB in total
      { payload: 'x' },
      { payload: quarter },
    ]);

    expect(entryIds(requests)).toEqual([
      ['0', '1', '2', '3'],
      ['4', '5'],
    ]);
  });

  it('counts UTF-8 bytes, not characters', async () => {
    const { queue, requests } = batchTarget();
    const half = 'é'.repeat(MiB / 4); // 2 bytes each

    await sendMessageBatch(queue, [{ payload: half }, { payload: half }, { payload: 'x' }]);

    expect(entryIds(requests)).toEqual([['0', '1'], ['2']]);
  });

  it('fails an entry over 1 MiB without sending it and sends the others', async () => {
    const { queue, requests } = batchTarget();

    const error = await batchError(
      sendMessageBatch(queue, [
        { payload: 'a' },
        { payload: 'x'.repeat(MiB + 1) },
        { payload: 'x'.repeat(MiB) },
      ]),
    );

    expect(entryIds(requests)).toEqual([['0'], ['2']]);
    expect(error.message).toBe('1 of 3 entries were not sent to SQS queue "orders"');
    expect(error.successful).toEqual([
      { index: 0, messageId: 'm-0' },
      { index: 2, messageId: 'm-2' },
    ]);
    expect(error.failed).toEqual([
      {
        index: 1,
        code: 'MessageTooLong',
        message: `Message is ${MiB + 1} bytes; SQS accepts at most ${MiB}`,
        senderFault: true,
      },
    ]);
  });

  it('reports entries SQS rejected, after all requests ran', async () => {
    const { queue, requests } = batchTarget(({ Entries = [] }) => ({
      Successful: Entries.filter(({ Id }) => Id !== '3' && Id !== '11').map(({ Id }) => ({
        Id,
        MessageId: `m-${Id}`,
        MD5OfMessageBody: '',
        SequenceNumber: `s-${Id}`,
      })),
      Failed: Entries.filter(({ Id }) => Id === '11' || Id === '3')
        .reverse()
        .map(({ Id }) => ({
          Id,
          Code: 'InvalidParameterValue',
          Message: 'bad',
          SenderFault: true,
        })),
    }));
    const entries = Array.from({ length: 12 }, (_, id) => ({ payload: { id } }));

    const error = await batchError(sendMessageBatch(queue, entries));

    expect(requests).toHaveLength(2);
    expect(error.successful.map(({ index }) => index)).toEqual([0, 1, 2, 4, 5, 6, 7, 8, 9, 10]);
    expect(error.successful[0]).toStrictEqual({
      index: 0,
      messageId: 'm-0',
      sequenceNumber: 's-0',
    });
    const failure = { code: 'InvalidParameterValue', message: 'bad', senderFault: true };
    expect(error.failed).toEqual<SendBatchFailure[]>([
      { index: 3, ...failure },
      { index: 11, ...failure },
    ]);
  });

  it('marks every entry of a request that throws as failed and still sends the next requests', async () => {
    const denied = Object.assign(new Error('not allowed'), {
      name: 'AccessDenied',
      $fault: 'client',
    });
    let call = 0;
    const { queue, requests } = batchTarget(async (input) => {
      call += 1;
      if (call === 1) {
        throw denied;
      }
      return allSent(input);
    });
    const entries = Array.from({ length: 12 }, (_, id) => ({ payload: { id } }));

    const error = await batchError(sendMessageBatch(queue, entries));

    expect(requests).toHaveLength(2);
    expect(error.failed).toEqual(
      Array.from({ length: 10 }, (_, index) => ({
        index,
        code: 'AccessDenied',
        message: 'not allowed',
        senderFault: true,
      })),
    );
    expect(error.successful).toEqual([
      { index: 10, messageId: 'm-10' },
      { index: 11, messageId: 'm-11' },
    ]);
  });

  it.each<[string, unknown]>([
    ['RequestThrottled', new RequestThrottled({ message: 'slow down', $metadata: {} })],
    ['KmsThrottled', new KmsThrottled({ message: 'slow down', $metadata: {} })],
    [
      'ThrottlingException',
      Object.assign(new Error('slow down'), { name: 'ThrottlingException', $fault: 'client' }),
    ],
    [
      'HTTP 429',
      Object.assign(new Error('slow down'), {
        name: 'Unknown',
        $fault: 'client',
        $metadata: { httpStatusCode: 429 },
      }),
    ],
    [
      '$retryable',
      Object.assign(new Error('slow down'), { name: 'Unknown', $fault: 'client', $retryable: {} }),
    ],
  ])(
    'marks a client fault that a retry can fix (%s) as not the sender fault',
    async (_label, thrown) => {
      expect(thrown).toHaveProperty('$fault', 'client');
      const { queue } = batchTarget(async () => {
        throw thrown;
      });

      const error = await batchError(sendMessageBatch(queue, [{ payload: { id: 1 } }]));

      expect(error.failed).toEqual([
        { index: 0, code: (thrown as Error).name, message: 'slow down', senderFault: false },
      ]);
    },
  );

  it.each(['RequestThrottled', 'KMS.ThrottlingException', 'ThrottlingException'])(
    'marks an entry SQS failed with %s as not the sender fault',
    async (code) => {
      const { queue } = batchTarget(({ Entries = [] }) => ({
        Failed: Entries.map(({ Id }) => ({ Id, Code: code, SenderFault: true })),
      }));

      const error = await batchError(sendMessageBatch(queue, [{ payload: { id: 1 } }]));

      expect(error.failed).toEqual([{ index: 0, code, message: undefined, senderFault: false }]);
    },
  );

  it('marks a network error as not the sender fault', async () => {
    const { queue } = batchTarget(async () => {
      throw Object.assign(new Error('socket hang up'), { name: 'TimeoutError' });
    });

    const error = await batchError(sendMessageBatch(queue, [{ payload: { id: 1 } }]));

    expect(error.failed).toEqual([
      { index: 0, code: 'TimeoutError', message: 'socket hang up', senderFault: false },
    ]);
  });

  describe('on a FIFO queue', () => {
    const fifoTarget = (handler?: BatchHandler) => {
      const { queue, requests } = batchTarget(handler);
      return { queue: { ...queue, url: 'https://sqs/orders.fifo' }, requests };
    };
    const rejectIndex =
      (rejected: string): BatchHandler =>
      ({ Entries = [] }) => ({
        Successful: Entries.filter(({ Id }) => Id !== rejected).map(({ Id }) => ({
          Id,
          MessageId: `m-${Id}`,
          MD5OfMessageBody: '',
        })),
        Failed: Entries.filter(({ Id }) => Id === rejected).map(({ Id }) => ({
          Id,
          Code: 'InternalError',
          SenderFault: false,
        })),
      });

    it('does not send the later entries of a group that failed, and still sends other groups', async () => {
      const { queue, requests } = fifoTarget(rejectIndex('2'));
      const entries = [
        ...Array.from({ length: 10 }, (_, id) => ({ payload: { id }, groupId: 'a' })),
        { payload: { id: 10 }, groupId: 'a' },
        { payload: { id: 11 }, groupId: 'b' },
      ];

      const error = await batchError(sendMessageBatch(queue, entries));

      expect(entryIds(requests)).toEqual([
        ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'],
        ['11'],
      ]);
      expect(error.failed).toEqual([
        { index: 2, code: 'InternalError', message: undefined, senderFault: false },
        {
          index: 10,
          code: 'NotSent',
          message: 'An earlier entry of group "a" failed',
          senderFault: false,
        },
      ]);
      expect(error.successful.map(({ index }) => index)).toEqual([0, 1, 3, 4, 5, 6, 7, 8, 9, 11]);
    });

    it('does not send the later entries of a group after an entry over 1 MiB', async () => {
      const { queue, requests } = fifoTarget();
      const entries = [
        { payload: 'x'.repeat(MiB + 1), groupId: 'a' },
        { payload: 'next', groupId: 'a' },
        { payload: 'other', groupId: 'b' },
      ];

      const error = await batchError(sendMessageBatch(queue, entries));

      expect(entryIds(requests)).toEqual([['2']]);
      expect(error.failed.map(({ index, code }) => ({ index, code }))).toEqual([
        { index: 0, code: 'MessageTooLong' },
        { index: 1, code: 'NotSent' },
      ]);
    });
  });

  it('sends nothing when one payload cannot be serialized', async () => {
    const { queue } = batchTarget();

    await expect(
      sendMessageBatch(queue, [{ payload: { id: 1 } }, { payload: { amount: 1n } }]),
    ).rejects.toThrow(SqsMessageConversionError);
    expect(queue.client.send).not.toHaveBeenCalled();
  });
});
