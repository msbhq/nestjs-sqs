import {
  ChangeMessageVisibilityBatchCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest';
import { Dispatcher } from '../../src/core/dispatcher.js';
import { ErrorReporter } from '../../src/core/error-reporter.js';
import type { SqsLogger } from '../../src/core/logger.js';
import { QueuePoller } from '../../src/core/poller.js';
import { JsonMessageConverter, type SqsListenerOptions, type SqsMessage } from '../../src/index.js';
import { client, createQueue, deleteQueue } from './elasticmq.js';

const queues: string[] = [];

async function queue(
  prefix: string,
  attributes: Record<string, string> = {},
  fifo = false,
): Promise<string> {
  const url = await createQueue(prefix, fifo, attributes);
  queues.push(url);
  return url;
}

function poll(
  url: string,
  invoke: (message: SqsMessage) => unknown,
  listener: SqsListenerOptions = {},
) {
  const onError = vi.fn();
  const logger: SqsLogger = { error: vi.fn(), warn: vi.fn() };
  const errorReporter = new ErrorReporter([onError], logger);
  const dispatcher = new Dispatcher({
    queue: 'it',
    converter: new JsonMessageConverter(),
    invoke,
    errorReporter,
  });
  const poller = new QueuePoller({
    queue: 'it',
    url,
    client,
    listener,
    dispatcher,
    errorReporter,
    logger,
  });
  poller.start();
  return { poller, onError, logger };
}

async function send(url: string, payload: unknown): Promise<void> {
  await client.send(
    new SendMessageCommand({ QueueUrl: url, MessageBody: JSON.stringify(payload) }),
  );
}

async function messageCounts(url: string) {
  const { Attributes } = await client.send(
    new GetQueueAttributesCommand({
      QueueUrl: url,
      AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
    }),
  );
  return Attributes;
}

describe('QueuePoller on ElasticMQ', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });
  afterAll(() => Promise.all(queues.map(deleteQueue)));

  it('consumes and deletes a message, and stop() cuts the 20-second long poll', async () => {
    const url = await queue('poller');
    await send(url, { id: 1 });
    const received: SqsMessage[] = [];

    const { poller, onError } = poll(url, (message) => {
      received.push(message);
    });
    await vi.waitFor(() => expect(received).toHaveLength(1), { timeout: 10_000 });
    const stopping = Date.now();
    await poller.stop(10_000);

    expect(Date.now() - stopping).toBeLessThan(2_000);
    expect(received[0]).toMatchObject({ body: { id: 1 }, receiveCount: 1, queue: 'it' });
    expect(onError).not.toHaveBeenCalled();
    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });

  it('keeps a message the listener failed on, so it comes back', async () => {
    const url = await queue('poller-retry');
    await send(url, { id: 1 });
    const receiveCounts: number[] = [];

    const { poller, onError } = poll(
      url,
      (message) => {
        receiveCounts.push(message.receiveCount);
        if (message.receiveCount === 1) {
          throw new Error('boom');
        }
      },
      { visibilityTimeout: 1 },
    );
    await vi.waitFor(() => expect(receiveCounts).toHaveLength(2), { timeout: 10_000 });
    await poller.stop(10_000);

    expect(receiveCounts).toEqual([1, 2]);
    expect(onError).toHaveBeenCalledExactlyOnceWith(
      new Error('boom'),
      expect.objectContaining({ kind: 'handler' }),
    );
    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });

  it('lets SQS move a message that always fails to the dead-letter queue', async () => {
    const dlqUrl = await queue('poller-dlq');
    const { Attributes } = await client.send(
      new GetQueueAttributesCommand({ QueueUrl: dlqUrl, AttributeNames: ['QueueArn'] }),
    );
    const url = await queue('poller-redrive', {
      RedrivePolicy: JSON.stringify({
        maxReceiveCount: 2,
        deadLetterTargetArn: Attributes?.QueueArn,
      }),
    });
    await send(url, { id: 1 });
    let attempts = 0;

    const { poller } = poll(
      url,
      () => {
        attempts += 1;
        throw new Error('boom');
      },
      { visibilityTimeout: 1 },
    );
    const dead = await vi.waitFor(
      async () => {
        const { Messages = [] } = await client.send(
          new ReceiveMessageCommand({ QueueUrl: dlqUrl, WaitTimeSeconds: 1 }),
        );
        expect(Messages).toHaveLength(1);
        return Messages;
      },
      { timeout: 15_000, interval: 100 },
    );
    await poller.stop(10_000);

    expect(dead[0]?.Body).toBe('{"id":1}');
    expect(attempts).toBe(2);
  });

  it('on a stop timeout, releases the running message so it can be received again at once', async () => {
    const url = await queue('poller-release');
    await send(url, { id: 1 });
    const sendSpy = vi.spyOn(client, 'send');
    let finish!: () => void;
    const running = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let started = false;

    const { poller, logger } = poll(url, () => {
      started = true;
      return running;
    });
    await vi.waitFor(() => expect(started).toBe(true), { timeout: 10_000 });
    await poller.stop(200);

    const { Messages = [] } = await client.send(
      new ReceiveMessageCommand({
        QueueUrl: url,
        WaitTimeSeconds: 1,
        MessageSystemAttributeNames: ['All'],
      }),
    );
    expect(Messages).toEqual([
      expect.objectContaining({
        Attributes: expect.objectContaining({ ApproximateReceiveCount: '2' }),
      }),
    ]);

    finish();
    await new Promise((resolve) => setTimeout(resolve, 100));
    const deletes = sendSpy.mock.calls.filter(
      ([command]) => command instanceof DeleteMessageCommand,
    );
    expect(deletes).toEqual([]);
    expect(logger.error).not.toHaveBeenCalled();
  });

  it('on a FIFO queue, runs groups in parallel, each in order, and skips the rest of a group after a failure', async () => {
    const url = await queue('poller-fifo', {}, true);
    for (const id of ['a1', 'a2', 'a3', 'b1', 'b2', 'b3']) {
      await client.send(
        new SendMessageCommand({
          QueueUrl: url,
          MessageBody: JSON.stringify({ id }),
          MessageGroupId: id.slice(0, 1),
          MessageDeduplicationId: id,
        }),
      );
    }
    const sendSpy = vi.spyOn(client, 'send');
    const deleted = () =>
      sendSpy.mock.calls.flatMap(([command]) =>
        command instanceof DeleteMessageCommand ? [command.input.ReceiptHandle] : [],
      );
    const handled: string[] = [];
    const receipts = new Map<string, string | undefined>();
    let finishB3!: () => void;
    const b3 = new Promise<void>((resolve) => {
      finishB3 = resolve;
    });

    const { poller } = poll(
      url,
      async (message) => {
        const { id } = message.body as { id: string };
        handled.push(`${id}#${message.receiveCount}`);
        receipts.set(id, message.raw.ReceiptHandle);
        if (id === 'b3' && message.receiveCount === 1) {
          await b3;
        }
        if (id === 'a2' && message.receiveCount === 1) {
          throw new Error('a2 failed');
        }
      },
      { batchSize: 10, visibilityTimeout: 2 },
    );

    // While b3 runs, the messages that succeeded are already deleted.
    await vi.waitFor(() => expect(handled).toEqual(expect.arrayContaining(['a2#1', 'b3#1'])), {
      timeout: 10_000,
    });
    // Groups run in parallel, so only the order within a group is fixed; a3 waits behind the failed a2.
    expect(handled.filter((entry) => entry.startsWith('a'))).toEqual(['a1#1', 'a2#1']);
    expect(handled.filter((entry) => entry.startsWith('b'))).toEqual(['b1#1', 'b2#1', 'b3#1']);
    await vi.waitFor(() => expect(deleted()).toHaveLength(3));
    expect(deleted()).toEqual(
      expect.arrayContaining([receipts.get('a1'), receipts.get('b1'), receipts.get('b2')]),
    );
    finishB3();

    // a2 comes back after its visibility timeout, then a3, never processed in the first receive.
    await vi.waitFor(() => expect(handled).toContain('a3#2'), { timeout: 10_000 });
    await poller.stop(10_000);

    expect(handled.filter((entry) => entry.startsWith('a'))).toEqual([
      'a1#1',
      'a2#1',
      'a2#2',
      'a3#2',
    ]);
    expect(handled.filter((entry) => entry.startsWith('b'))).toEqual(['b1#1', 'b2#1', 'b3#1']);
    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });

  it('on a FIFO queue, stop() releases the rest of a group at once, and SQS holds it until the running message is deleted', async () => {
    const url = await queue('poller-fifo-stop', {}, true);
    for (const id of ['a1', 'a2', 'a3']) {
      await client.send(
        new SendMessageCommand({
          QueueUrl: url,
          MessageBody: JSON.stringify({ id }),
          MessageGroupId: 'a',
          MessageDeduplicationId: id,
        }),
      );
    }
    const sendSpy = vi.spyOn(client, 'send');
    const started: string[] = [];
    let finishA1!: () => void;
    const a1 = new Promise<void>((resolve) => {
      finishA1 = resolve;
    });

    // Above the test duration: only the release can make a2 and a3 visible again in time.
    const { poller, logger } = poll(
      url,
      async (message) => {
        const { id } = message.body as { id: string };
        started.push(id);
        if (id === 'a1') {
          await a1;
        }
      },
      { batchSize: 10, visibilityTimeout: 60 },
    );
    await vi.waitFor(() => expect(started).toEqual(['a1']), { timeout: 10_000 });

    const stopping = poller.stop(10_000);
    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      'SQS queue "it": 2 message(s) not started at shutdown are released for redelivery',
    );
    const release = sendSpy.mock.calls.findIndex(
      ([command]) => command instanceof ChangeMessageVisibilityBatchCommand,
    );
    await sendSpy.mock.results[release]?.value;
    const receive = async () => {
      const { Messages = [] } = await client.send(
        new ReceiveMessageCommand({ QueueUrl: url, WaitTimeSeconds: 1, MaxNumberOfMessages: 10 }),
      );
      return Messages.map(({ Body }) => Body);
    };
    expect(await receive()).toEqual([]);

    finishA1();
    await stopping;

    expect(await receive()).toEqual(['{"id":"a2"}', '{"id":"a3"}']);
    expect(started).toEqual(['a1']);
    expect(logger.error).not.toHaveBeenCalled();
  });
});
