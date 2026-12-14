import type { SQSClient } from '@aws-sdk/client-sqs';
import { JsonMessageConverter, type MessageConverter } from './converter.js';
import { SqsConfigurationError } from './errors.js';

/** One queue, as a value of `SqsModuleOptions.queues`. */
export interface SqsQueueOptions {
  /** Queue URL. `undefined` accepts an unset environment variable; an enabled queue without URL fails at startup. */
  readonly url: string | undefined;
  /** Client for this queue, created and destroyed by the app. Default: `SqsModuleOptions.client`. */
  readonly client?: SQSClient;
  /** `false`: listeners on this queue do not start and sending to it throws. Default: `true`. */
  readonly enabled?: boolean;
  /** Body format of this queue, used to send and to receive. Default: `JsonMessageConverter`. */
  readonly converter?: MessageConverter;
}

/** Queues by logical name. */
export type SqsQueues = Readonly<Record<string, SqsQueueOptions>>;

export interface ResolvedQueue {
  readonly name: string;
  readonly url: string;
  readonly client: SQSClient;
  readonly converter: MessageConverter;
}

export const defaultConverter: MessageConverter = new JsonMessageConverter();

/** @throws SqsConfigurationError If the queue is unknown, disabled or has no URL. */
export function resolveQueue(
  queues: SqsQueues,
  name: string,
  defaultClient: SQSClient,
): ResolvedQueue {
  const queue = Object.hasOwn(queues, name) ? queues[name] : undefined;
  if (!queue) {
    throw new SqsConfigurationError(`Unknown SQS queue "${name}"`);
  }
  if (queue.enabled === false) {
    throw new SqsConfigurationError(`SQS queue "${name}" is disabled`);
  }
  if (!queue.url) {
    throw new SqsConfigurationError(`SQS queue "${name}" has no URL`);
  }
  return {
    name,
    url: queue.url,
    client: queue.client ?? defaultClient,
    converter: queue.converter ?? defaultConverter,
  };
}
