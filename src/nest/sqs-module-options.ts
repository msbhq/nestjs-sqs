import type { SQSClient } from '@aws-sdk/client-sqs';
import type { FactoryProvider, ModuleMetadata } from '@nestjs/common';
import type { SqsQueues } from '../core/queue-registry.js';

/** Options of `SqsModule.forRoot`. */
export interface SqsModuleOptions {
  /** Default client, used by queues without their own `client`. Created and destroyed by the app: the module never calls `destroy()`. */
  readonly client: SQSClient;
  /** Queues by logical name. Listeners and `SqsTemplate` refer to these names. */
  readonly queues: SqsQueues;
  /** `false`: no listener starts, for apps that only send (CLI, batch). Default: `true`. */
  readonly startListeners?: boolean;
  /**
   * Time to wait for in-flight messages on shutdown, in milliseconds: an integer from 0 to
   * 2147483647, checked at bootstrap. Default: 20000.
   */
  readonly shutdownTimeoutMs?: number;
}

/** Options of `SqsModule.forRootAsync`. */
export interface SqsModuleAsyncOptions {
  /** Modules that export the providers in `inject`. */
  readonly imports?: ModuleMetadata['imports'];
  /** Providers passed to `useFactory`, in order. */
  readonly inject?: FactoryProvider['inject'];
  /** Returns the module options. */
  readonly useFactory: FactoryProvider<SqsModuleOptions>['useFactory'];
}
