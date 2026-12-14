import { type DynamicModule, Global, Module } from '@nestjs/common';
import { DiscoveryModule } from '@nestjs/core';
import type { SqsQueueOptions } from '../core/queue-registry.js';
import { SqsDiscovery } from '../nest/sqs-discovery.js';
import { SqsTemplate } from '../nest/sqs-template.js';
import { InMemorySqsTemplate } from './in-memory-sqs-template.js';
import { SqsTestDispatchers } from './sqs-test-dispatchers.js';
import { SqsTestHarness } from './sqs-test-harness.js';
import { SQS_TESTING_OPTIONS } from './tokens.js';

/** Options of `SqsTestingModule.forRoot`. */
export interface SqsTestingModuleOptions {
  /**
   * Known queues and their converter. The app's `SqsModuleOptions.queues` fits as is.
   * When set, an unknown queue name throws as in production, in decorators and in calls.
   * Default: any name, JSON.
   */
  readonly queues?: Readonly<Record<string, Pick<SqsQueueOptions, 'converter'>>>;
}

/**
 * Replaces `SqsModule` in tests: `SqsTemplate` records messages in memory and nothing polls.
 * The listeners are checked at bootstrap as in production, and `SqsTestHarness.deliver` calls them.
 */
@Global()
@Module({})
export class SqsTestingModule {
  /**
   * @param options Known queues. Default: any queue name.
   * @returns The global module, providing `SqsTemplate` and `SqsTestHarness`.
   */
  static forRoot(options: SqsTestingModuleOptions = {}): DynamicModule {
    return {
      module: SqsTestingModule,
      global: true,
      imports: [DiscoveryModule],
      providers: [
        { provide: SQS_TESTING_OPTIONS, useValue: options },
        InMemorySqsTemplate,
        { provide: SqsTemplate, useExisting: InMemorySqsTemplate },
        SqsDiscovery,
        SqsTestDispatchers,
        SqsTestHarness,
      ],
      exports: [SqsTemplate, SqsTestHarness],
    };
  }
}
