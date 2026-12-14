import type { SqsMessage } from './message.js';

/**
 * Options of `@SqsListener`. The message is deleted when the listener resolves and kept when it throws.
 * The body format is the queue's `converter`.
 */
export interface SqsListenerOptions {
  /**
   * Messages per poll, 1–10, processed in parallel; the next poll starts when all are done. Default: 1.
   * On a FIFO queue, the messages of one group run one at a time, in order; after a failure, the
   * later ones of the group are not processed and come back after their visibility timeout.
   */
  readonly batchSize?: number;
  /** Long-polling wait, 0–20 seconds. Default: 20. */
  readonly waitTimeSeconds?: number;
  /** Visibility timeout of received messages, in seconds. Default: the queue's timeout. */
  readonly visibilityTimeout?: number;
}

/** Where an error passed to `@OnSqsError` handlers happened. */
export interface SqsErrorContext {
  /** Logical queue name. */
  readonly queue: string;
  /**
   * `handler`: the listener threw; `conversion`: the body could not be converted; `receive` / `delete`: the SQS call failed.
   * Minor versions may add kinds: keep a default branch when you switch on it.
   */
  readonly kind: 'handler' | 'conversion' | 'receive' | 'delete';
  /**
   * The message, when the error concerns one (`handler`, `conversion`, `delete`).
   * On `conversion`, `body` is `undefined`: read `rawBody`.
   */
  readonly message?: SqsMessage;
}

/** Signature of a `@SqsListener` method. */
export type SqsListenerMethod = (message: SqsMessage<never>) => unknown;

/** Signature of an `@OnSqsError` method. */
export type SqsErrorHandlerMethod = (
  error: unknown,
  context: SqsErrorContext,
) => void | Promise<void>;
