import { SetMetadata } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { SqsConfigurationError } from '../core/errors.js';
import type {
  SqsErrorHandlerMethod,
  SqsListenerMethod,
  SqsListenerOptions,
} from '../core/listener.js';
import { SQS_ERROR_HANDLER_METADATA, SQS_LISTENER_METADATA } from './tokens.js';

export interface SqsListenerMetadata {
  readonly queue: string;
  readonly options: SqsListenerOptions;
}

export interface SqsErrorHandlerMetadata {
  readonly queue?: string;
}

const reflector = new Reflector();

/**
 * Marks a method as the listener of a queue. One listener per queue and one queue per method.
 * The method receives an `SqsMessage`; the message is deleted when it resolves and kept when it throws.
 *
 * @param queue Logical queue name, a key of `SqsModuleOptions.queues`.
 * @param options Polling options.
 * @returns The method decorator.
 * @throws SqsConfigurationError When the method already has `@SqsListener`; at startup, if the queue is unknown or already has a listener.
 */
export function SqsListener(queue: string, options: SqsListenerOptions = {}) {
  const metadata: SqsListenerMetadata = { queue, options };
  return <T extends SqsListenerMethod>(
    target: object,
    key: string | symbol,
    descriptor: TypedPropertyDescriptor<T>,
  ): void => {
    assertNotDecorated(SQS_LISTENER_METADATA, '@SqsListener', target, key, descriptor.value);
    SetMetadata(SQS_LISTENER_METADATA, metadata)(target, key, descriptor);
  };
}

/**
 * Marks a method as an error handler, called with `(error, context)`. Several handlers may exist.
 * Observational only: the message is not deleted, so SQS retries and the DLQ apply.
 * An error thrown by a handler is logged with the Nest `Logger`; other handlers still run and the listener keeps going.
 * With no handler for a queue, errors are logged with the Nest `Logger`.
 *
 * @param queue Logical queue name. Default: all queues.
 * @returns The method decorator.
 * @throws SqsConfigurationError When the method already has `@OnSqsError`.
 */
export function OnSqsError(queue?: string) {
  const metadata: SqsErrorHandlerMetadata = queue === undefined ? {} : { queue };
  return <T extends SqsErrorHandlerMethod>(
    target: object,
    key: string | symbol,
    descriptor: TypedPropertyDescriptor<T>,
  ): void => {
    assertNotDecorated(SQS_ERROR_HANDLER_METADATA, '@OnSqsError', target, key, descriptor.value);
    SetMetadata(SQS_ERROR_HANDLER_METADATA, metadata)(target, key, descriptor);
  };
}

function assertNotDecorated(
  metadataKey: symbol,
  decorator: string,
  target: object,
  key: string | symbol,
  method: unknown,
): void {
  if (typeof method === 'function' && reflector.get(metadataKey, method) !== undefined) {
    const owner = target.constructor.name;
    throw new SqsConfigurationError(`${owner}.${String(key)} has ${decorator} twice`);
  }
}
