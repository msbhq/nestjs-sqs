import {
  ChangeMessageVisibilityBatchCommand,
  DeleteMessageCommand,
  type Message,
  ReceiveMessageCommand,
  type ReceiveMessageCommandInput,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import type { Dispatcher, DispatchResult } from './dispatcher.js';
import type { ErrorReporter } from './error-reporter.js';
import { SqsConfigurationError } from './errors.js';
import type { SqsListenerOptions } from './listener.js';
import type { SqsLogger } from './logger.js';
import type { SqsMessage } from './message.js';

// https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html
// https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html
const MAX_BATCH_SIZE = 10;
const MAX_WAIT_TIME_SECONDS = 20;
const MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200;

const FIRST_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;
// After an empty short poll or an unexpected error, so the loop does not spin.
const PAUSE_MS = 1_000;

export interface QueuePollerOptions {
  /** Logical queue name. */
  readonly queue: string;
  readonly url: string;
  /** Narrowed so tests can pass a fake. */
  readonly client: Pick<SQSClient, 'send'>;
  readonly listener: SqsListenerOptions;
  readonly dispatcher: Dispatcher;
  readonly errorReporter: ErrorReporter;
  readonly logger: SqsLogger;
}

/** Messages of one receive. Once `abandoned` by a shutdown timeout, its results are ignored. */
interface Batch {
  /** Not started yet, and not skipped after a failure in their FIFO group: released on stop. */
  readonly waiting: Set<Message>;
  /** In the dispatcher: released on a shutdown timeout. */
  readonly running: Set<Message>;
  /** Deletes and releases in flight, awaited on stop. */
  readonly calls: Set<Promise<unknown>>;
  abandoned: boolean;
}

/** Receives messages from one queue and dispatches them to its listener. */
export class QueuePoller {
  private readonly receiveInput: ReceiveMessageCommandInput;
  private readonly fifo: boolean;
  private readonly abort = new AbortController();
  private loop: Promise<void> | undefined;
  private stopping: Promise<void> | undefined;
  private batch: Batch | undefined;

  /** @throws SqsConfigurationError If a listener option is out of range. */
  constructor(private readonly options: QueuePollerOptions) {
    const { batchSize, waitTimeSeconds, visibilityTimeout } = checkListenerOptions(
      options.queue,
      options.listener,
    );
    this.receiveInput = {
      QueueUrl: options.url,
      MaxNumberOfMessages: batchSize,
      WaitTimeSeconds: waitTimeSeconds,
      ...(visibilityTimeout === undefined ? {} : { VisibilityTimeout: visibilityTimeout }),
      // `toSqsMessage` reads ApproximateReceiveCount, SentTimestamp and the FIFO IDs. Older 3.x
      // clients drop MessageSystemAttributeNames, so ask with the deprecated name too.
      AttributeNames: ['All'],
      MessageSystemAttributeNames: ['All'],
      MessageAttributeNames: ['All'],
    };
    this.fifo = options.url.endsWith('.fifo');
  }

  /** @throws Error If the poller was already started. */
  start(): void {
    if (this.loop !== undefined) {
      throw new Error(`Poller of SQS queue "${this.options.queue}" is already started`);
    }
    this.loop = this.run();
  }

  /**
   * Stops receiving: no message starts after this call, and the ones not started are made
   * visible again at once. Waits for running messages, at most `timeoutMs`; those still running
   * then are made visible again, and their results ignored. Idempotent; never rejects.
   */
  stop(timeoutMs: number): Promise<void> {
    if (this.loop === undefined) {
      return Promise.resolve();
    }
    this.stopping ??= this.shutdown(this.loop, timeoutMs);
    return this.stopping;
  }

  private async run(): Promise<void> {
    let failures = 0;
    while (!this.abort.signal.aborted) {
      try {
        const messages = await this.receive();
        if (messages === undefined) {
          await this.wait(backoffMs(failures++));
          continue;
        }
        failures = 0;
        if (messages.length > 0) {
          await this.process(messages);
        } else if (this.receiveInput.WaitTimeSeconds === 0) {
          await this.wait(PAUSE_MS);
        }
      } catch (error) {
        this.options.logger.error(`SQS poller of queue "${this.options.queue}" failed`, error);
        await this.wait(PAUSE_MS);
      }
    }
  }

  /** `undefined` when the receive failed (reported) or was aborted by `stop`. */
  private async receive(): Promise<Message[] | undefined> {
    const { client, queue, errorReporter } = this.options;
    try {
      const output = await client.send(new ReceiveMessageCommand(this.receiveInput), {
        abortSignal: this.abort.signal,
      });
      return output.Messages ?? [];
    } catch (error) {
      if (!this.abort.signal.aborted) {
        await errorReporter.report(error, { queue, kind: 'receive' });
      }
      return undefined;
    }
  }

  /**
   * Runs groups in parallel: one message each, or on a FIFO queue one message group each.
   * @throws The first unexpected group error, once every group has ended.
   */
  private async process(messages: Message[]): Promise<void> {
    const batch: Batch = {
      waiting: new Set(messages),
      running: new Set(),
      calls: new Set(),
      abandoned: false,
    };
    this.batch = batch;
    try {
      // stop() was called during the receive, before these messages could be released.
      if (this.abort.signal.aborted) {
        await this.releaseWaiting(batch);
        return;
      }
      const results = await Promise.allSettled(
        this.groups(messages).map((group) => this.processGroup(group, batch)),
      );
      const failure = results.find((result) => result.status === 'rejected');
      if (failure) {
        throw failure.reason;
      }
    } finally {
      this.batch = undefined;
    }
  }

  // As Spring Cloud AWS does: once a message of a group fails, the later ones of the group are not
  // processed, so they come back after their visibility timeout, behind the failed one.
  private async processGroup(group: ReadonlyArray<Message>, batch: Batch): Promise<void> {
    for (const [index, raw] of group.entries()) {
      // stop() released the waiting ones.
      if (this.abort.signal.aborted) {
        return;
      }
      if (!(await this.handle(raw, batch))) {
        for (const message of group.slice(index + 1)) {
          batch.waiting.delete(message);
        }
        return;
      }
    }
  }

  /** Dispatches one message and deletes it on success. `true` when it was deleted. */
  private async handle(raw: Message, batch: Batch): Promise<boolean> {
    batch.waiting.delete(raw);
    batch.running.add(raw);
    let result: DispatchResult;
    try {
      result = await this.options.dispatcher.dispatch(raw);
    } catch (error) {
      this.options.logger.error(
        `SQS dispatch failed on queue "${this.options.queue}"; the message is kept`,
        error,
      );
      return false;
    } finally {
      batch.running.delete(raw);
    }
    // An abandoned message was released: another consumer may already have it.
    if (!result.ok || batch.abandoned) {
      return false;
    }
    return this.track(batch, this.delete(result.message));
  }

  private async track<T>(batch: Batch, call: Promise<T>): Promise<T> {
    batch.calls.add(call);
    try {
      return await call;
    } finally {
      batch.calls.delete(call);
    }
  }

  private async delete(message: SqsMessage): Promise<boolean> {
    const { client, url, queue, errorReporter } = this.options;
    try {
      await client.send(
        new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: message.raw.ReceiptHandle }),
      );
      return true;
    } catch (error) {
      await errorReporter.report(error, { queue, kind: 'delete', message });
      return false;
    }
  }

  private groups(messages: ReadonlyArray<Message>): Message[][] {
    if (!this.fifo) {
      return messages.map((message) => [message]);
    }
    const groups = new Map<string | undefined, Message[]>();
    for (const message of messages) {
      const groupId = message.Attributes?.MessageGroupId;
      groups.set(groupId, [...(groups.get(groupId) ?? []), message]);
    }
    return [...groups.values()];
  }

  private async shutdown(loop: Promise<void>, timeoutMs: number): Promise<void> {
    this.abort.abort();
    const released = this.releaseWaiting(this.batch);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = new Promise<boolean>((resolve) => {
      timer = setTimeout(resolve, timeoutMs, true);
    });
    const drained = loop.then(
      () => false,
      () => false,
    );
    const late = await Promise.race([drained, timedOut]);
    clearTimeout(timer);
    if (late) {
      await this.abandon();
    }
    await released;
  }

  /** Releases the waiting messages of `batch` in one call, tracked so stop() awaits it. */
  private releaseWaiting(batch: Batch | undefined): Promise<void> {
    if (!batch) {
      return Promise.resolve();
    }
    const waiting = [...batch.waiting];
    batch.waiting.clear();
    return this.track(batch, this.release(waiting, 'not started'));
  }

  /** Releases the running messages of the current batch and waits for its SQS calls. */
  private async abandon(): Promise<void> {
    const batch = this.batch;
    if (!batch) {
      return;
    }
    batch.abandoned = true;
    await Promise.allSettled([...batch.calls, this.release([...batch.running], 'still running')]);
  }

  /** Visibility 0: another consumer receives them at once. Failures are logged, never thrown. */
  private async release(
    messages: ReadonlyArray<Message>,
    state: 'still running' | 'not started',
  ): Promise<void> {
    if (messages.length === 0) {
      return;
    }
    const { client, url, queue, logger } = this.options;
    logger.warn(
      `SQS queue "${queue}": ${messages.length} message(s) ${state} at shutdown are released for redelivery`,
    );
    const failure = `SQS could not release in-flight messages of queue "${queue}" on shutdown`;
    try {
      const output = await client.send(
        new ChangeMessageVisibilityBatchCommand({
          QueueUrl: url,
          Entries: messages.map((message, index) => ({
            Id: String(index),
            ReceiptHandle: message.ReceiptHandle,
            VisibilityTimeout: 0,
          })),
        }),
      );
      if (output.Failed?.length) {
        logger.error(failure, output.Failed);
      }
    } catch (error) {
      logger.error(failure, error);
    }
  }

  /** Resolves after `ms`, or at once when `stop` is called. */
  private wait(ms: number): Promise<void> {
    const signal = this.abort.signal;
    return new Promise((resolve) => {
      if (signal.aborted) {
        resolve();
        return;
      }
      const done = () => {
        clearTimeout(timer);
        signal.removeEventListener('abort', done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      signal.addEventListener('abort', done);
    });
  }
}

/**
 * Applies the defaults and checks the ranges of listener options.
 * @throws SqsConfigurationError If an option is out of range.
 */
export function checkListenerOptions(queue: string, listener: SqsListenerOptions) {
  const integer = (name: string, value: number, min: number, max: number) => {
    if (!Number.isInteger(value) || value < min || value > max) {
      throw new SqsConfigurationError(
        `Listener of SQS queue "${queue}": ${name} must be an integer from ${min} to ${max}, got ${value}`,
      );
    }
    return value;
  };
  const { batchSize = 1, waitTimeSeconds = MAX_WAIT_TIME_SECONDS, visibilityTimeout } = listener;
  return {
    batchSize: integer('batchSize', batchSize, 1, MAX_BATCH_SIZE),
    waitTimeSeconds: integer('waitTimeSeconds', waitTimeSeconds, 0, MAX_WAIT_TIME_SECONDS),
    visibilityTimeout:
      visibilityTimeout === undefined
        ? undefined
        : integer('visibilityTimeout', visibilityTimeout, 0, MAX_VISIBILITY_TIMEOUT_SECONDS),
  };
}

// Exponential, with jitter: half of the delay is fixed, half is random.
function backoffMs(failures: number): number {
  const ceiling = Math.min(FIRST_BACKOFF_MS * 2 ** failures, MAX_BACKOFF_MS);
  return ceiling / 2 + (Math.random() * ceiling) / 2;
}
