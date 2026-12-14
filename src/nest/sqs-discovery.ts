import { Inject, Injectable } from '@nestjs/common';
import { DiscoveryService, MetadataScanner, Reflector } from '@nestjs/core';
import { SqsConfigurationError } from '../core/errors.js';
import type { SqsErrorHandlerMethod, SqsListenerOptions } from '../core/listener.js';
import type { SqsMessage } from '../core/message.js';
import type { SqsErrorHandlerMetadata, SqsListenerMetadata } from './decorators.js';
import { SQS_ERROR_HANDLER_METADATA, SQS_LISTENER_METADATA } from './tokens.js';

type InstanceWrapper = ReturnType<DiscoveryService['getProviders']>[number];

export interface DiscoveredListener {
  /** `Class.method`, for error messages. */
  readonly name: string;
  readonly options: SqsListenerOptions;
  readonly invoke: (message: SqsMessage) => unknown;
}

export interface QueueHandlers {
  readonly listener: DiscoveredListener;
  /** The queue's own `@OnSqsError('queue')` handlers, then the `@OnSqsError()` ones, each in discovery order. */
  readonly errorHandlers: ReadonlyArray<SqsErrorHandlerMethod>;
}

/** Finds the `@SqsListener` and `@OnSqsError` methods of the app's providers and controllers. */
@Injectable()
export class SqsDiscovery {
  constructor(
    @Inject(DiscoveryService) private readonly discovery: DiscoveryService,
    @Inject(MetadataScanner) private readonly scanner: MetadataScanner,
    @Inject(Reflector) private readonly reflector: Reflector,
  ) {}

  /**
   * @param queues Known queues by name; `undefined` accepts any name.
   * @returns The handlers of each queue that has a listener.
   * @throws SqsConfigurationError If a method names an unknown queue or is on a request-scoped or
   * transient provider, or if a queue has two listeners.
   */
  discover(queues: Readonly<Record<string, unknown>> | undefined): Map<string, QueueHandlers> {
    const listeners = new Map<string, DiscoveredListener>();
    const queueErrorHandlers = new Map<string, SqsErrorHandlerMethod[]>();
    const globalErrorHandlers: SqsErrorHandlerMethod[] = [];

    for (const wrapper of [...this.discovery.getProviders(), ...this.discovery.getControllers()]) {
      const instance: unknown = wrapper.instance;
      if (wrapper.isAlias || typeof instance !== 'object' || instance === null) {
        continue;
      }
      const prototype = Object.getPrototypeOf(instance);
      for (const key of this.scanner.getAllMethodNames(prototype)) {
        const name = `${instance.constructor.name}.${key}`;
        const method = prototype[key];
        const listener = this.reflector.get<SqsListenerMetadata | undefined>(
          SQS_LISTENER_METADATA,
          method,
        );
        if (listener) {
          const where = `${name}: @SqsListener on SQS queue "${listener.queue}"`;
          assertSingleton(wrapper, where);
          assertKnown(queues, listener.queue, where);
          const other = listeners.get(listener.queue);
          if (other) {
            throw new SqsConfigurationError(
              `SQS queue "${listener.queue}" has two listeners: ${other.name} and ${name}`,
            );
          }
          const invoke = liveCall<DiscoveredListener['invoke']>(instance, key);
          listeners.set(listener.queue, { name, options: listener.options, invoke });
        }

        const errorHandler = this.reflector.get<SqsErrorHandlerMetadata | undefined>(
          SQS_ERROR_HANDLER_METADATA,
          method,
        );
        if (errorHandler) {
          const { queue } = errorHandler;
          const invoke = liveCall<SqsErrorHandlerMethod>(instance, key);
          if (queue === undefined) {
            assertSingleton(wrapper, `${name}: @OnSqsError on all SQS queues`);
            globalErrorHandlers.push(invoke);
          } else {
            const where = `${name}: @OnSqsError on SQS queue "${queue}"`;
            assertSingleton(wrapper, where);
            assertKnown(queues, queue, where);
            queueErrorHandlers.set(queue, [...(queueErrorHandlers.get(queue) ?? []), invoke]);
          }
        }
      }
    }

    const handlers = new Map<string, QueueHandlers>();
    for (const [queue, listener] of listeners) {
      const errorHandlers = [...(queueErrorHandlers.get(queue) ?? []), ...globalErrorHandlers];
      handlers.set(queue, { listener, errorHandlers });
    }
    return handlers;
  }
}

// Looks the method up at each call, so a method replaced after startup (a test spy) is the one called.
function liveCall<F extends (...args: never[]) => unknown>(
  instance: object,
  key: string,
): (...args: Parameters<F>) => ReturnType<F> {
  return (...args) => Reflect.apply(Reflect.get(instance, key), instance, args) as ReturnType<F>;
}

// A poller has no request to resolve a request-scoped instance for, nor a consumer for a transient one.
function assertSingleton(wrapper: InstanceWrapper, where: string): void {
  if (wrapper.isTransient || !wrapper.isDependencyTreeStatic()) {
    throw new SqsConfigurationError(
      `${where} must be on a singleton provider, not a request-scoped or transient one`,
    );
  }
}

function assertKnown(
  queues: Readonly<Record<string, unknown>> | undefined,
  queue: string,
  where: string,
) {
  if (queues !== undefined && !Object.hasOwn(queues, queue)) {
    throw new SqsConfigurationError(`${where}: the queue is not in SqsModuleOptions.queues`);
  }
}
