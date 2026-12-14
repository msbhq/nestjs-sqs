import {
  Inject,
  Injectable,
  type OnApplicationBootstrap,
  type OnModuleDestroy,
} from '@nestjs/common';
import { Dispatcher } from '../core/dispatcher.js';
import { ErrorReporter } from '../core/error-reporter.js';
import { SqsConfigurationError } from '../core/errors.js';
import { checkListenerOptions, QueuePoller } from '../core/poller.js';
import { resolveQueue } from '../core/queue-registry.js';
import { NestSqsLogger } from './nest-sqs-logger.js';
import { SqsDiscovery } from './sqs-discovery.js';
import type { SqsModuleOptions } from './sqs-module-options.js';
import { SQS_MODULE_OPTIONS } from './tokens.js';

// Spring Cloud AWS's listenerShutdownTimeout; leaves time before the Kubernetes 30 s SIGKILL.
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 20_000;
// setTimeout turns a larger delay, NaN or a negative one into 1 ms.
const MAX_TIMEOUT_MS = 2_147_483_647;

/** Validates the listeners at bootstrap, starts their pollers and stops them on shutdown. */
@Injectable()
export class SqsLifecycle implements OnApplicationBootstrap, OnModuleDestroy {
  private pollers: QueuePoller[] = [];
  private shutdownTimeoutMs = DEFAULT_SHUTDOWN_TIMEOUT_MS;

  constructor(
    @Inject(SQS_MODULE_OPTIONS) private readonly options: SqsModuleOptions,
    @Inject(SqsDiscovery) private readonly discovery: SqsDiscovery,
  ) {}

  // Runs after the onModuleInit of every module, so listeners see an initialized app.
  onApplicationBootstrap(): void {
    this.shutdownTimeoutMs = checkShutdownTimeout(this.options.shutdownTimeoutMs);
    const pollers = this.createPollers();
    if (this.options.startListeners === false) {
      return;
    }
    for (const poller of pollers) {
      poller.start();
    }
    this.pollers = pollers;
  }

  // Nest runs every onModuleDestroy before any beforeApplicationShutdown or onApplicationShutdown,
  // where Mongoose and TypeORM close their connections; a global module's runs after the others'.
  async onModuleDestroy(): Promise<void> {
    await Promise.all(this.pollers.map((poller) => poller.stop(this.shutdownTimeoutMs)));
  }

  /** Builds every poller before starting any, so a configuration error starts nothing. */
  private createPollers(): QueuePoller[] {
    const { client, queues } = this.options;
    const logger = new NestSqsLogger();
    const pollers: QueuePoller[] = [];
    for (const [queue, { listener, errorHandlers }] of this.discovery.discover(queues)) {
      try {
        checkListenerOptions(queue, listener.options);
        if (queues[queue]?.enabled === false) {
          continue;
        }
        const target = resolveQueue(queues, queue, client);
        const errorReporter = new ErrorReporter(errorHandlers, logger);
        const dispatcher = new Dispatcher({
          queue,
          converter: target.converter,
          invoke: listener.invoke,
          errorReporter,
        });
        pollers.push(
          new QueuePoller({
            queue,
            url: target.url,
            client: target.client,
            listener: listener.options,
            dispatcher,
            errorReporter,
            logger,
          }),
        );
      } catch (error) {
        if (error instanceof SqsConfigurationError) {
          throw new SqsConfigurationError(`${listener.name}: ${error.message}`, { cause: error });
        }
        throw error;
      }
    }
    // Send-only queues: a listened queue without URL already failed above, with its listener's name.
    for (const [name, queue] of Object.entries(queues)) {
      if (queue.enabled !== false && !queue.url) {
        throw new SqsConfigurationError(`SQS queue "${name}" has no URL`);
      }
    }
    return pollers;
  }
}

function checkShutdownTimeout(timeoutMs = DEFAULT_SHUTDOWN_TIMEOUT_MS): number {
  if (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > MAX_TIMEOUT_MS) {
    throw new SqsConfigurationError(
      `SqsModuleOptions.shutdownTimeoutMs must be an integer from 0 to ${MAX_TIMEOUT_MS}, got ${timeoutMs}`,
    );
  }
  return timeoutMs;
}
