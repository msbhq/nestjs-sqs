import { getEventListeners } from 'node:events';
import {
  ChangeMessageVisibilityBatchCommand,
  type ChangeMessageVisibilityBatchCommandInput,
  type ChangeMessageVisibilityBatchCommandOutput,
  DeleteMessageCommand,
  type DeleteMessageCommandInput,
  type DeleteMessageCommandOutput,
  type Message,
  ReceiveMessageCommand,
  type ReceiveMessageCommandInput,
  type ReceiveMessageCommandOutput,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Dispatcher } from '../../src/core/dispatcher.js';
import { ErrorReporter } from '../../src/core/error-reporter.js';
import type { SqsLogger } from '../../src/core/logger.js';
import { QueuePoller } from '../../src/core/poller.js';
import {
  JsonMessageConverter,
  SqsConfigurationError,
  type SqsListenerOptions,
  type SqsMessage,
} from '../../src/index.js';

const URL = 'https://sqs/orders';
const FIFO_URL = 'https://sqs/orders.fifo';

type Reply<T> = Partial<T> | Promise<Partial<T>>;

interface Receive {
  readonly command: ReceiveMessageCommand;
  readonly signal: AbortSignal | undefined;
  readonly at: number;
}

/** Answers receives from `replies`; with no reply left, waits like a long poll until aborted. */
function fakeSqs() {
  const receives: Receive[] = [];
  const replies: Array<Reply<ReceiveMessageCommandOutput> | Error> = [];
  const deletes: DeleteMessageCommandInput[] = [];
  const releases: ChangeMessageVisibilityBatchCommandInput[] = [];
  const handlers = {
    delete: (_input: DeleteMessageCommandInput): Reply<DeleteMessageCommandOutput> => ({}),
    release: (
      _input: ChangeMessageVisibilityBatchCommandInput,
    ): Reply<ChangeMessageVisibilityBatchCommandOutput> => ({}),
  };
  const send = vi.fn(async (command: unknown, options?: { abortSignal?: AbortSignal }) => {
    if (command instanceof ReceiveMessageCommand) {
      const signal = options?.abortSignal;
      receives.push({ command, signal, at: Date.now() });
      const reply = replies.shift();
      if (reply instanceof Error) {
        throw reply;
      }
      return reply ?? untilAborted(signal);
    }
    if (command instanceof DeleteMessageCommand) {
      deletes.push(command.input);
      return handlers.delete(command.input);
    }
    if (command instanceof ChangeMessageVisibilityBatchCommand) {
      releases.push(command.input);
      return handlers.release(command.input);
    }
    throw new Error(`Unexpected command ${String(command)}`);
  });
  return {
    client: { send } as unknown as Pick<SQSClient, 'send'>,
    send,
    receives,
    replies,
    deletes,
    releases,
    handlers,
    /** Receipt handles of the deletes, in call order. */
    deleted: () => deletes.map(({ ReceiptHandle }) => ReceiptHandle),
    /** Receipt handles of each release call. */
    released: () => releases.map(({ Entries = [] }) => Entries.map((e) => e.ReceiptHandle)),
  };
}

function untilAborted(signal: AbortSignal | undefined): Promise<never> {
  return new Promise((_resolve, reject) => {
    signal?.addEventListener(
      'abort',
      () => reject(Object.assign(new Error('Request aborted'), { name: 'AbortError' })),
      { once: true },
    );
  });
}

function message(id: number, body = JSON.stringify({ id })): Message {
  return {
    MessageId: `m-${id}`,
    ReceiptHandle: `r-${id}`,
    Body: body,
    Attributes: { ApproximateReceiveCount: '1', SentTimestamp: '1765450800000' },
  };
}

/** Message `<group><n>`, such as `a1`, of FIFO group `group`. */
function grouped(id: string): Message {
  return {
    MessageId: `m-${id}`,
    ReceiptHandle: `r-${id}`,
    Body: JSON.stringify({ id }),
    Attributes: {
      ApproximateReceiveCount: '1',
      SentTimestamp: '1765450800000',
      MessageGroupId: id.slice(0, 1),
    },
  };
}

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

const pollers: QueuePoller[] = [];

function setup(listener: SqsListenerOptions = {}, invoke = vi.fn(), url = URL) {
  const sqs = fakeSqs();
  const onError = vi.fn();
  const logger: SqsLogger = { error: vi.fn(), warn: vi.fn() };
  const errorReporter = new ErrorReporter([onError], logger);
  const dispatcher = new Dispatcher({
    queue: 'orders',
    converter: new JsonMessageConverter(),
    invoke,
    errorReporter,
  });
  const poller = new QueuePoller({
    queue: 'orders',
    url,
    client: sqs.client,
    listener,
    dispatcher,
    errorReporter,
    logger,
  });
  pollers.push(poller);
  return { poller, sqs, onError, logger, dispatcher, errorReporter, invoke };
}

/** Runs pending promise callbacks and timers due now, without moving the fake clock. */
const settle = () => vi.advanceTimersByTimeAsync(0);

function track(promise: Promise<void>): { readonly done: boolean } {
  const state = { done: false };
  void promise.then(() => {
    state.done = true;
  });
  return state;
}

const idOf = (message: SqsMessage) => (message.body as { id: number }).id;

/** A listener that records the messages it starts and waits for `finish(id)` on the held ones. */
function heldListener(held: ReadonlyArray<string>, failing: ReadonlyArray<string> = []) {
  const started: string[] = [];
  const running = new Map(held.map((id) => [id, deferred()]));
  const invoke = vi.fn(async (message: SqsMessage) => {
    const { id } = message.body as { id: string };
    started.push(id);
    await running.get(id)?.promise;
    if (failing.includes(id)) {
      throw new Error(`${id} failed`);
    }
  });
  const finish = (id: string) => running.get(id)?.resolve();
  return { started, invoke, finish };
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(async () => {
  const stopped = Promise.all(pollers.splice(0).map((poller) => poller.stop(0)));
  await settle();
  await stopped;
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('QueuePoller', () => {
  describe('options', () => {
    it.each<[SqsListenerOptions, Partial<ReceiveMessageCommandInput>]>([
      [{}, { MaxNumberOfMessages: 1, WaitTimeSeconds: 20 }],
      [
        { batchSize: 10, waitTimeSeconds: 0, visibilityTimeout: 43_200 },
        { MaxNumberOfMessages: 10, WaitTimeSeconds: 0, VisibilityTimeout: 43_200 },
      ],
      [
        { visibilityTimeout: 0 },
        { MaxNumberOfMessages: 1, WaitTimeSeconds: 20, VisibilityTimeout: 0 },
      ],
    ])('receives with %j and all attributes, cancellable', async (listener, expected) => {
      const { poller, sqs } = setup(listener);

      poller.start();
      await settle();

      expect(sqs.receives).toHaveLength(1);
      const [{ command, signal }] = sqs.receives as [Receive];
      expect(command.input).toStrictEqual({
        QueueUrl: URL,
        ...expected,
        AttributeNames: ['All'],
        MessageSystemAttributeNames: ['All'],
        MessageAttributeNames: ['All'],
      });
      expect(signal).toBeInstanceOf(AbortSignal);
    });

    it.each<[SqsListenerOptions, string]>([
      [{ batchSize: 0 }, 'batchSize must be an integer from 1 to 10, got 0'],
      [{ batchSize: 11 }, 'batchSize must be an integer from 1 to 10, got 11'],
      [{ batchSize: 1.5 }, 'batchSize must be an integer from 1 to 10, got 1.5'],
      [{ batchSize: Number.NaN }, 'batchSize must be an integer from 1 to 10, got NaN'],
      [{ waitTimeSeconds: -1 }, 'waitTimeSeconds must be an integer from 0 to 20, got -1'],
      [{ waitTimeSeconds: 21 }, 'waitTimeSeconds must be an integer from 0 to 20, got 21'],
      [{ visibilityTimeout: -1 }, 'visibilityTimeout must be an integer from 0 to 43200, got -1'],
      [
        { visibilityTimeout: 43_201 },
        'visibilityTimeout must be an integer from 0 to 43200, got 43201',
      ],
    ])('rejects %j', (listener, reason) => {
      expect(() => setup(listener)).toThrow(
        new SqsConfigurationError(`Listener of SQS queue "orders": ${reason}`),
      );
    });
  });

  it('dispatches the messages of one receive in parallel, deletes each when it succeeds and receives again when all are done', async () => {
    // A standard queue ignores group IDs (fair queues set them).
    const { started, invoke, finish } = heldListener(['a1', 'a2']);
    const { poller, sqs } = setup({ batchSize: 2 }, invoke);
    sqs.replies.push({ Messages: [grouped('a1'), grouped('a2')] });

    poller.start();
    await settle();

    expect(started).toEqual(['a1', 'a2']);
    finish('a1');
    await settle();
    expect(sqs.deletes).toEqual([{ QueueUrl: URL, ReceiptHandle: 'r-a1' }]);
    expect(sqs.receives).toHaveLength(1);

    finish('a2');
    await settle();
    expect(sqs.deleted()).toEqual(['r-a1', 'r-a2']);
    expect(sqs.receives).toHaveLength(2);
  });

  describe('on a FIFO queue', () => {
    it('runs groups in parallel and the messages of a group one at a time, in receive order', async () => {
      const { started, invoke, finish } = heldListener(['a1', 'a2', 'b1', 'b2']);
      const { poller, sqs } = setup({ batchSize: 4 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'b1', 'a2', 'b2'].map(grouped) });

      poller.start();
      await settle();
      expect(started).toEqual(['a1', 'b1']);

      finish('b1');
      await settle();
      expect(started).toEqual(['a1', 'b1', 'b2']);
      expect(sqs.deleted()).toEqual(['r-b1']);

      finish('a1');
      await settle();
      expect(started).toEqual(['a1', 'b1', 'b2', 'a2']);
      expect(sqs.deleted()).toEqual(['r-b1', 'r-a1']);

      finish('a2');
      finish('b2');
      await settle();
      expect(sqs.deleted()).toEqual(['r-b1', 'r-a1', 'r-a2', 'r-b2']);
      expect(sqs.receives).toHaveLength(2);
    });

    it('after a failure, skips the rest of its group only: no delete, no release', async () => {
      const { started, invoke } = heldListener([], ['a2']);
      const { poller, sqs, onError } = setup({ batchSize: 5 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'a2', 'b1', 'a3', 'b2'].map(grouped) });

      poller.start();
      await settle();

      expect(started).toEqual(['a1', 'b1', 'a2', 'b2']);
      expect(sqs.deleted()).toEqual(['r-a1', 'r-b1', 'r-b2']);
      expect(sqs.releases).toEqual([]);
      expect(onError).toHaveBeenCalledExactlyOnceWith(new Error('a2 failed'), {
        queue: 'orders',
        kind: 'handler',
        message: expect.objectContaining({ id: 'm-a2', groupId: 'a' }),
      });
      expect(sqs.receives).toHaveLength(2);
    });

    it('after a failed delete, skips the rest of the group', async () => {
      const { started, invoke } = heldListener([]);
      const { poller, sqs, onError } = setup({ batchSize: 3 }, invoke, FIFO_URL);
      sqs.handlers.delete = ({ ReceiptHandle }) =>
        ReceiptHandle === 'r-a1' ? Promise.reject(new Error('denied')) : {};
      sqs.replies.push({ Messages: ['a1', 'a2', 'b1'].map(grouped) });

      poller.start();
      await settle();

      expect(started).toEqual(['a1', 'b1']);
      expect(sqs.deleted()).toEqual(['r-a1', 'r-b1']);
      expect(sqs.releases).toEqual([]);
      expect(onError).toHaveBeenCalledExactlyOnceWith(
        new Error('denied'),
        expect.objectContaining({
          kind: 'delete',
          message: expect.objectContaining({ id: 'm-a1' }),
        }),
      );
    });

    it('on stop(), starts no other message of a group and releases the ones not started in one call, at once', async () => {
      const { started, invoke, finish } = heldListener(['a1', 'b1']);
      const { poller, sqs, logger } = setup({ batchSize: 4 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'a2', 'a3', 'b1'].map(grouped) });
      poller.start();
      await settle();

      const stopped = track(poller.stop(5_000));
      await settle();

      expect(sqs.released()).toEqual([['r-a2', 'r-a3']]);
      expect(sqs.releases[0]?.Entries?.[0]).toEqual({
        Id: '0',
        ReceiptHandle: 'r-a2',
        VisibilityTimeout: 0,
      });
      expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
        'SQS queue "orders": 2 message(s) not started at shutdown are released for redelivery',
      );
      expect(sqs.deletes).toEqual([]);

      finish('a1');
      await settle();
      expect(started).toEqual(['a1', 'b1']);
      expect(sqs.deleted()).toEqual(['r-a1']);
      expect(stopped.done).toBe(false);

      finish('b1');
      await settle();
      expect(stopped.done).toBe(true);
      expect(sqs.deleted()).toEqual(['r-a1', 'r-b1']);
      expect(sqs.released()).toHaveLength(1);
      expect(sqs.receives).toHaveLength(1);
    });

    it('releases the not started messages at stop and the running one at the timeout', async () => {
      const { started, invoke, finish } = heldListener(['a1']);
      const { poller, sqs, logger } = setup({ batchSize: 3 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'a2', 'b1'].map(grouped) });
      poller.start();
      await settle();

      const stopped = track(poller.stop(1_000));
      await vi.advanceTimersByTimeAsync(1_000);

      expect(stopped.done).toBe(true);
      expect(sqs.deleted()).toEqual(['r-b1']);
      expect(sqs.released()).toEqual([['r-a2'], ['r-a1']]);
      expect(vi.mocked(logger.warn).mock.calls).toEqual([
        ['SQS queue "orders": 1 message(s) not started at shutdown are released for redelivery'],
        ['SQS queue "orders": 1 message(s) still running at shutdown are released for redelivery'],
      ]);

      finish('a1');
      await settle();
      expect(started).toEqual(['a1', 'b1']);
      expect(sqs.deleted()).toEqual(['r-b1']);
      expect(sqs.released()).toHaveLength(2);
    });

    it('releases each message once when another group still runs at the timeout', async () => {
      const { started, invoke, finish } = heldListener(['a1', 'b1']);
      const { poller, sqs } = setup({ batchSize: 4 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'a2', 'b1', 'b2'].map(grouped) });
      poller.start();
      await settle();

      const stopped = track(poller.stop(1_000));
      await settle();
      finish('a1');
      await settle();
      expect(sqs.deleted()).toEqual(['r-a1']);
      await vi.advanceTimersByTimeAsync(1_000);

      expect(stopped.done).toBe(true);
      expect(sqs.released()).toEqual([['r-a2', 'r-b2'], ['r-b1']]);

      finish('b1');
      await settle();
      expect(started).toEqual(['a1', 'b1']);
      expect(sqs.deleted()).toEqual(['r-a1']);
      expect(sqs.released()).toHaveLength(2);
    });

    it('with a delete in flight at the timeout, starts no other message of its group and waits for the delete and the release', async () => {
      const { started, invoke, finish } = heldListener(['a1']);
      const { poller, sqs } = setup({ batchSize: 2 }, invoke, FIFO_URL);
      const deleting = deferred();
      const releasing = deferred();
      sqs.handlers.delete = () => deleting.promise.then(() => ({}));
      sqs.handlers.release = () => releasing.promise.then(() => ({}));
      sqs.replies.push({ Messages: ['a1', 'a2'].map(grouped) });
      poller.start();
      await settle();

      const stopped = track(poller.stop(1_000));
      await settle();
      finish('a1');
      await settle();
      expect(sqs.deleted()).toEqual(['r-a1']);
      await vi.advanceTimersByTimeAsync(1_000);
      expect(stopped.done).toBe(false);

      deleting.resolve();
      await settle();
      expect(stopped.done).toBe(false);

      releasing.resolve();
      await settle();
      expect(stopped.done).toBe(true);
      expect(started).toEqual(['a1']);
      expect(sqs.released()).toEqual([['r-a2']]);
      expect(sqs.receives).toHaveLength(1);
    });

    it('on stop(), does not release the rest of a group that failed', async () => {
      const { started, invoke, finish } = heldListener(['b1'], ['a1']);
      const { poller, sqs } = setup({ batchSize: 4 }, invoke, FIFO_URL);
      sqs.replies.push({ Messages: ['a1', 'a2', 'b1', 'b2'].map(grouped) });
      poller.start();
      await settle();
      expect(started).toEqual(['a1', 'b1']);

      const stopped = track(poller.stop(1_000));
      await vi.advanceTimersByTimeAsync(1_000);

      expect(stopped.done).toBe(true);
      expect(sqs.released()).toEqual([['r-b2'], ['r-b1']]);
      expect(sqs.deletes).toEqual([]);
      finish('b1');
    });

    it('runs the messages without group ID one at a time, in receive order', async () => {
      const { started, invoke, finish } = heldListener(['n1', 'n2']);
      const { poller, sqs } = setup({ batchSize: 3 }, invoke, FIFO_URL);
      sqs.replies.push({
        Messages: [1, 2, 3].map((id) => message(id, JSON.stringify({ id: `n${id}` }))),
      });

      poller.start();
      await settle();
      expect(started).toEqual(['n1']);

      finish('n1');
      await settle();
      expect(started).toEqual(['n1', 'n2']);
      expect(sqs.deleted()).toEqual(['r-1']);

      finish('n2');
      await settle();
      expect(started).toEqual(['n1', 'n2', 'n3']);
      expect(sqs.deleted()).toEqual(['r-1', 'r-2', 'r-3']);
      expect(sqs.receives).toHaveLength(2);
    });
  });

  it('deletes only the messages the listener processed', async () => {
    const { poller, sqs, onError } = setup(
      { batchSize: 3 },
      vi.fn((message: SqsMessage) => {
        if (idOf(message) === 2) {
          throw new Error('boom');
        }
      }),
    );
    sqs.replies.push({ Messages: [message(1), message(2), message(3, '{not json')] });

    poller.start();
    await settle();

    expect(sqs.deleted()).toEqual(['r-1']);
    expect(onError.mock.calls.map(([, context]) => [context.kind, context.message.id])).toEqual([
      ['handler', 'm-2'],
      ['conversion', 'm-3'],
    ]);
  });

  describe('when the delete fails', () => {
    it('reports each message and keeps polling', async () => {
      const denied = new Error('denied');
      const { poller, sqs, onError } = setup({ batchSize: 2 });
      sqs.handlers.delete = () => Promise.reject(denied);
      sqs.replies.push({ Messages: [message(1), message(2)] }, {});

      poller.start();
      await settle();

      expect(onError.mock.calls).toEqual([
        [
          denied,
          { queue: 'orders', kind: 'delete', message: expect.objectContaining({ id: 'm-1' }) },
        ],
        [
          denied,
          { queue: 'orders', kind: 'delete', message: expect.objectContaining({ id: 'm-2' }) },
        ],
      ]);
      expect(sqs.receives).toHaveLength(3);
    });
  });

  it.each([
    [1, [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 0, 1_000]],
    [0, [500, 1_000, 2_000, 4_000, 8_000, 15_000, 15_000, 0, 500]],
  ])(
    'with random() = %d, backs off after receive errors, capped, reset by a success',
    async (random, delays) => {
      vi.spyOn(Math, 'random').mockReturnValue(random);
      const down = new Error('down');
      const { poller, sqs, onError } = setup();
      sqs.replies.push(...Array.from({ length: 7 }, () => down), {}, down);

      poller.start();
      await vi.advanceTimersByTimeAsync(200_000);

      const times = sqs.receives.map(({ at }) => at);
      expect(times.slice(1).map((at, index) => at - (times[index] as number))).toEqual(delays);
      expect(onError).toHaveBeenCalledTimes(8);
      expect(onError).toHaveBeenCalledWith(down, { queue: 'orders', kind: 'receive' });
    },
  );

  describe('stop()', () => {
    it('aborts a long poll at once and does not report the abort', async () => {
      const { poller, sqs, onError, logger } = setup();
      poller.start();
      await settle();

      const stopped = track(poller.stop(30_000));
      await settle();

      expect(stopped.done).toBe(true);
      expect(sqs.receives[0]?.signal?.aborted).toBe(true);
      expect(sqs.receives).toHaveLength(1);
      expect(onError).not.toHaveBeenCalled();
      expect(logger.error).not.toHaveBeenCalled();
    });

    it('cuts the back-off wait', async () => {
      const { poller, sqs } = setup();
      sqs.replies.push(new Error('down'));
      poller.start();
      await settle();

      const stopped = track(poller.stop(30_000));
      await settle();

      expect(stopped.done).toBe(true);
      expect(sqs.receives).toHaveLength(1);
      expect(vi.getTimerCount()).toBe(0);
      expect(getEventListeners(sqs.receives[0]?.signal as AbortSignal, 'abort')).toEqual([]);
    });

    it('waits for in-flight messages and deletes them', async () => {
      const listener = deferred();
      const { poller, sqs } = setup(
        {},
        vi.fn(() => listener.promise),
      );
      sqs.replies.push({ Messages: [message(1)] });
      poller.start();
      await settle();

      const stopped = track(poller.stop(30_000));
      await vi.advanceTimersByTimeAsync(29_999);
      expect(stopped.done).toBe(false);

      listener.resolve();
      await settle();

      expect(stopped.done).toBe(true);
      expect(vi.getTimerCount()).toBe(0);
      expect(sqs.deletes).toEqual([{ QueueUrl: URL, ReceiptHandle: 'r-1' }]);
      expect(sqs.releases).toEqual([]);
      expect(sqs.receives).toHaveLength(1);
    });

    it('releases a receive that ends after the call in one call, dispatches none of it and waits for the release', async () => {
      const received = deferred<Partial<ReceiveMessageCommandOutput>>();
      const releasing = deferred();
      const invoke = vi.fn();
      const { poller, sqs } = setup({ batchSize: 2 }, invoke);
      sqs.replies.push(received.promise);
      sqs.handlers.release = () => releasing.promise.then(() => ({}));
      poller.start();
      await settle();

      const stopped = track(poller.stop(5_000));
      await settle();
      expect(stopped.done).toBe(false);

      received.resolve({ Messages: [message(1), message(2)] });
      await settle();
      expect(invoke).not.toHaveBeenCalled();
      expect(sqs.released()).toEqual([['r-1', 'r-2']]);
      expect(stopped.done).toBe(false);

      releasing.resolve();
      await settle();
      expect(stopped.done).toBe(true);
      expect(sqs.deletes).toEqual([]);
      expect(sqs.receives).toHaveLength(1);
    });

    it.each([
      ['before', 4_000],
      ['after', 6_000],
    ])('waits for a delete in flight that ends %s the timeout', async (_label, deleteMs) => {
      const { poller, sqs } = setup();
      sqs.handlers.delete = () => new Promise((resolve) => setTimeout(resolve, deleteMs, {}));
      sqs.replies.push({ Messages: [message(1)] });
      poller.start();
      await settle();
      expect(sqs.deleted()).toEqual(['r-1']);

      const stopped = track(poller.stop(5_000));
      await vi.advanceTimersByTimeAsync(deleteMs - 1);
      expect(stopped.done).toBe(false);
      await vi.advanceTimersByTimeAsync(1);

      expect(stopped.done).toBe(true);
      expect(sqs.releases).toEqual([]);
    });

    it('after the timeout, deletes finished messages, releases running ones and ignores their result', async () => {
      const slow = deferred();
      const { poller, sqs, logger } = setup(
        { batchSize: 2 },
        vi.fn((message: SqsMessage) => (idOf(message) === 2 ? slow.promise : undefined)),
      );
      sqs.replies.push({ Messages: [message(1), message(2)] });
      poller.start();
      await settle();

      const stopped = track(poller.stop(5_000));
      await vi.advanceTimersByTimeAsync(4_999);
      expect(stopped.done).toBe(false);
      await vi.advanceTimersByTimeAsync(1);

      expect(stopped.done).toBe(true);
      expect(sqs.deleted()).toEqual(['r-1']);
      expect(sqs.releases).toEqual([
        { QueueUrl: URL, Entries: [{ Id: '0', ReceiptHandle: 'r-2', VisibilityTimeout: 0 }] },
      ]);

      slow.resolve();
      await settle();
      expect(sqs.deletes).toHaveLength(1);
      expect(sqs.receives).toHaveLength(1);
      expect(logger.error).not.toHaveBeenCalled();
      expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
        'SQS queue "orders": 1 message(s) still running at shutdown are released for redelivery',
      );
    });

    it.each<[string, () => Reply<ChangeMessageVisibilityBatchCommandOutput>, unknown]>([
      ['throws', () => Promise.reject(new Error('denied')), new Error('denied')],
      [
        'returns failed entries',
        () => ({ Failed: [{ Id: '0', Code: 'MessageNotInflight', SenderFault: true }] }),
        [{ Id: '0', Code: 'MessageNotInflight', SenderFault: true }],
      ],
    ])('logs a release that %s and still resolves', async (_label, release, logged) => {
      const { poller, sqs, logger } = setup(
        {},
        vi.fn(() => deferred().promise),
      );
      sqs.handlers.release = release;
      sqs.replies.push({ Messages: [message(1)] });
      poller.start();
      await settle();

      const stopped = poller.stop(1_000);
      await vi.advanceTimersByTimeAsync(1_000);

      await expect(stopped).resolves.toBeUndefined();
      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        'SQS could not release in-flight messages of queue "orders" on shutdown',
        logged,
      );
    });

    it('resolves before start() without calling SQS, and returns the same promise when called again', async () => {
      const { poller, sqs } = setup();

      await expect(poller.stop(1_000)).resolves.toBeUndefined();
      expect(sqs.send).not.toHaveBeenCalled();

      poller.start();
      expect(poller.stop(1_000)).toBe(poller.stop(2_000));
    });
  });

  it('throws when started twice', () => {
    const { poller } = setup();
    poller.start();

    expect(() => poller.start()).toThrow('Poller of SQS queue "orders" is already started');
  });

  it('pauses 1 s after an empty receive without long polling', async () => {
    const { poller, sqs } = setup({ waitTimeSeconds: 0 });
    sqs.replies.push({}, {}, { Messages: [message(1)] }, {});

    poller.start();
    await settle();
    expect(sqs.receives).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(999);
    expect(sqs.receives).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(sqs.receives).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(1_000);

    expect(sqs.receives).toHaveLength(4);
    // Only the pause in progress listens; ended pauses removed their listener.
    expect(getEventListeners(sqs.receives[0]?.signal as AbortSignal, 'abort')).toHaveLength(1);
  });

  it('keeps polling after an unexpected error, after a 1 s pause', async () => {
    const { poller, sqs, logger, dispatcher, errorReporter } = setup();
    const reporterBug = new Error('reporter bug');
    const dispatchBug = new Error('dispatch bug');
    vi.spyOn(errorReporter, 'report').mockRejectedValueOnce(reporterBug);
    vi.spyOn(dispatcher, 'dispatch').mockRejectedValueOnce(dispatchBug);
    sqs.replies.push(new Error('down'), { Messages: [message(1)] }, { Messages: [message(2)] });

    poller.start();
    await vi.advanceTimersByTimeAsync(999);
    expect(sqs.receives).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);

    expect(logger.error).toHaveBeenCalledTimes(2);
    expect(logger.error).toHaveBeenNthCalledWith(
      1,
      'SQS poller of queue "orders" failed',
      reporterBug,
    );
    expect(logger.error).toHaveBeenNthCalledWith(
      2,
      'SQS dispatch failed on queue "orders"; the message is kept',
      dispatchBug,
    );
    expect(sqs.deleted()).toEqual(['r-2']);
    expect(sqs.receives).toHaveLength(4);
  });

  it('after an unexpected error in one message, receives again only when the others are done, and stop() waits for them', async () => {
    const { started, invoke, finish } = heldListener(['b1']);
    const { poller, sqs, logger, errorReporter } = setup({ batchSize: 2 }, invoke);
    const reporterBug = new Error('reporter bug');
    vi.spyOn(errorReporter, 'report').mockRejectedValueOnce(reporterBug);
    sqs.handlers.delete = ({ ReceiptHandle }) =>
      ReceiptHandle === 'r-a1' ? Promise.reject(new Error('denied')) : {};
    sqs.replies.push({ Messages: [grouped('a1'), grouped('b1')] });

    poller.start();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(started).toEqual(['a1', 'b1']);
    expect(sqs.receives).toHaveLength(1);

    const stopped = track(poller.stop(30_000));
    await settle();
    expect(stopped.done).toBe(false);

    finish('b1');
    await settle();
    expect(stopped.done).toBe(true);
    expect(sqs.deleted()).toEqual(['r-a1', 'r-b1']);
    expect(sqs.receives).toHaveLength(1);
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      'SQS poller of queue "orders" failed',
      reporterBug,
    );
  });
});
