import { type DynamicModule, Global, Module } from '@nestjs/common';
import { DiscoveryModule } from '@nestjs/core';
import { SqsDiscovery } from './sqs-discovery.js';
import { SqsLifecycle } from './sqs-lifecycle.js';
import type { SqsModuleAsyncOptions, SqsModuleOptions } from './sqs-module-options.js';
import { SqsTemplate } from './sqs-template.js';
import { SQS_MODULE_OPTIONS } from './tokens.js';

/** Global module: provides `SqsTemplate` and starts the `@SqsListener` methods of the app. */
@Global()
@Module({})
export class SqsModule {
  /**
   * @param options Clients, queues and lifecycle options.
   * @returns The global module.
   */
  static forRoot(options: SqsModuleOptions): DynamicModule {
    return {
      module: SqsModule,
      global: true,
      imports: [DiscoveryModule],
      providers: [
        { provide: SQS_MODULE_OPTIONS, useValue: options },
        SqsTemplate,
        SqsDiscovery,
        SqsLifecycle,
      ],
      exports: [SqsTemplate],
    };
  }

  /**
   * @param options Factory of the module options, with its imports and injected providers.
   * @returns The global module.
   */
  static forRootAsync(options: SqsModuleAsyncOptions): DynamicModule {
    return {
      module: SqsModule,
      global: true,
      imports: [DiscoveryModule, ...(options.imports ?? [])],
      providers: [
        {
          provide: SQS_MODULE_OPTIONS,
          useFactory: options.useFactory,
          inject: options.inject ?? [],
        },
        SqsTemplate,
        SqsDiscovery,
        SqsLifecycle,
      ],
      exports: [SqsTemplate],
    };
  }
}
