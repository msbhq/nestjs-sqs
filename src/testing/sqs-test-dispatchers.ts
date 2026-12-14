import { Inject, Injectable, type OnApplicationBootstrap } from '@nestjs/common';
import { Dispatcher } from '../core/dispatcher.js';
import { ErrorReporter } from '../core/error-reporter.js';
import { SqsConfigurationError } from '../core/errors.js';
import { checkListenerOptions } from '../core/poller.js';
import { NestSqsLogger } from '../nest/nest-sqs-logger.js';
import { SqsDiscovery } from '../nest/sqs-discovery.js';
import { InMemorySqsTemplate } from './in-memory-sqs-template.js';
import type { SqsTestingModuleOptions } from './sqs-testing.module.js';
import { SQS_TESTING_OPTIONS } from './tokens.js';

/** Validates the listeners at bootstrap, as `SqsModule` does, and builds their dispatchers; nothing polls. */
@Injectable()
export class SqsTestDispatchers implements OnApplicationBootstrap {
  private dispatchers: ReadonlyMap<string, Dispatcher> | undefined;

  constructor(
    @Inject(SQS_TESTING_OPTIONS) private readonly options: SqsTestingModuleOptions,
    @Inject(SqsDiscovery) private readonly discovery: SqsDiscovery,
    @Inject(InMemorySqsTemplate) private readonly template: InMemorySqsTemplate,
  ) {}

  onApplicationBootstrap(): void {
    const logger = new NestSqsLogger();
    const dispatchers = new Map<string, Dispatcher>();
    for (const [queue, { listener, errorHandlers }] of this.discovery.discover(
      this.options.queues,
    )) {
      try {
        checkListenerOptions(queue, listener.options);
      } catch (error) {
        throw new SqsConfigurationError(`${listener.name}: ${(error as Error).message}`, {
          cause: error,
        });
      }
      const dispatcher = new Dispatcher({
        queue,
        converter: this.template.converterOf(queue),
        invoke: listener.invoke,
        errorReporter: new ErrorReporter(errorHandlers, logger),
      });
      dispatchers.set(queue, dispatcher);
    }
    this.dispatchers = dispatchers;
  }

  get(queue: string): Dispatcher {
    if (this.dispatchers === undefined) {
      throw new SqsConfigurationError(
        'SqsTestHarness.deliver runs after the application bootstrap: call init() on the testing module',
      );
    }
    const dispatcher = this.dispatchers.get(queue);
    if (!dispatcher) {
      throw new SqsConfigurationError(`SQS queue "${queue}" has no @SqsListener`);
    }
    return dispatcher;
  }
}
