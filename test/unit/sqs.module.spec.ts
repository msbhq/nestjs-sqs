import {
  DeleteMessageCommand,
  type DeleteMessageCommandInput,
  type Message,
  ReceiveMessageCommand,
  type ReceiveMessageCommandInput,
  SQSClient,
} from '@aws-sdk/client-sqs';
import {
  type BeforeApplicationShutdown,
  type DynamicModule,
  type INestApplicationContext,
  Inject,
  Injectable,
  type LoggerService,
  Module,
  type OnApplicationShutdown,
  type OnModuleInit,
  type Provider,
  Scope,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { QueuePoller } from '../../src/core/poller.js';
import {
  OnSqsError,
  SqsConfigurationError,
  type SqsErrorContext,
  SqsListener,
  type SqsMessage,
  SqsModule,
  type SqsModuleOptions,
  SqsTemplate,
} from '../../src/index.js';

const CONFIG = Symbol('config');

@Module({ providers: [{ provide: CONFIG, useValue: 'https://sqs/orders' }], exports: [CONFIG] })
class ConfigModule {}

@Injectable()
class Sender {
  constructor(@Inject(SqsTemplate) readonly template: SqsTemplate) {}
}

@Module({ providers: [Sender] })
class FeatureModule {}

describe('SqsModule', () => {
  let app: INestApplicationContext | undefined;
  afterEach(() => app?.close());

  const options: SqsModuleOptions = {
    client: new SQSClient({ region: 'eu-west-1' }),
    queues: {
      orders: { url: 'https://sqs/orders' },
      paused: { url: 'https://sqs/paused', enabled: false },
    },
  };
  const sent: unknown[] = [];
  beforeEach(() => {
    sent.length = 0;
    vi.spyOn(options.client, 'send').mockImplementation(async (command: { input: unknown }) => {
      sent.push(command.input);
      return { MessageId: 'm-1' };
    });
  });

  async function boot(sqsModule: DynamicModule): Promise<SqsTemplate> {
    @Module({ imports: [sqsModule, FeatureModule] })
    class AppModule {}
    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    return app.get(Sender).template;
  }

  it('forRoot provides SqsTemplate globally', async () => {
    const template = await boot(SqsModule.forRoot(options));

    expect(template).toBeInstanceOf(SqsTemplate);
    await expect(template.send('missing', {})).rejects.toThrow(SqsConfigurationError);
    await expect(template.sendBatch('paused', [{ payload: {} }])).rejects.toThrow(
      SqsConfigurationError,
    );
    await expect(template.send('orders', { id: 1 })).resolves.toEqual({ messageId: 'm-1' });
    expect(sent).toEqual([{ QueueUrl: 'https://sqs/orders', MessageBody: '{"id":1}' }]);
  });

  it('forRootAsync builds the options from injected providers', async () => {
    const template = await boot(
      SqsModule.forRootAsync({
        imports: [ConfigModule],
        inject: [CONFIG],
        useFactory: (url: string) => ({ ...options, queues: { late: { url } } }),
      }),
    );

    await expect(template.send('orders', {})).rejects.toThrow(SqsConfigurationError);
    await expect(template.send('late', {})).resolves.toEqual({ messageId: 'm-1' });
    expect(sent).toEqual([{ QueueUrl: 'https://sqs/orders', MessageBody: '{}' }]);
  });
});

/** An SQS client whose receives long-poll until a reply for their URL comes, or until aborted. */
function fakeSqs() {
  const client = new SQSClient({ region: 'eu-west-1' });
  const receives: Array<{ input: ReceiveMessageCommandInput; signal: AbortSignal | undefined }> =
    [];
  const queued = new Map<string | undefined, Message[][]>();
  const polling = new Map<string | undefined, (messages: Message[]) => void>();
  const deletes: DeleteMessageCommandInput[] = [];
  const send = async (command: unknown, options?: { abortSignal?: AbortSignal }) => {
    if (command instanceof ReceiveMessageCommand) {
      const url = command.input.QueueUrl;
      const signal = options?.abortSignal;
      receives.push({ input: command.input, signal });
      const messages = queued.get(url)?.shift() ?? (await longPoll(url, signal));
      return { Messages: messages };
    }
    if (command instanceof DeleteMessageCommand) {
      deletes.push(command.input);
      return {};
    }
    throw new Error(`Unexpected command ${String(command)}`);
  };
  const longPoll = (url: string | undefined, signal: AbortSignal | undefined) =>
    new Promise<Message[]>((resolve, reject) => {
      polling.set(url, resolve);
      signal?.addEventListener('abort', () => {
        polling.delete(url);
        reject(Object.assign(new Error('Request aborted'), { name: 'AbortError' }));
      });
    });
  vi.spyOn(client, 'send').mockImplementation(send as never);
  return {
    client,
    receives,
    deletes,
    reply(url: string, ...messages: Message[]) {
      const poll = polling.get(url);
      polling.delete(url);
      if (poll) {
        poll(messages);
      } else {
        queued.set(url, [...(queued.get(url) ?? []), messages]);
      }
    },
  };
}

function message(id: number): Message {
  return {
    MessageId: `m-${id}`,
    ReceiptHandle: `r-${id}`,
    Body: JSON.stringify({ id }),
    Attributes: { ApproximateReceiveCount: '1', SentTimestamp: '1765450800000' },
  };
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

const ORDERS = 'https://sqs/orders';
const SMS = 'https://sqs/sms';

@Injectable()
class OrderListener {
  readonly received: SqsMessage[] = [];
  failWith: Error | undefined;
  running: Promise<void> | undefined;

  @SqsListener('orders')
  async handle(message: SqsMessage): Promise<void> {
    this.received.push(message);
    if (this.failWith) {
      throw this.failWith;
    }
    await this.running;
  }
}

@Injectable()
class SmsListener {
  @SqsListener('sms', { batchSize: 5, waitTimeSeconds: 10, visibilityTimeout: 60 })
  handle(_message: SqsMessage): void {}
}

const errorLog: Array<[string, unknown, SqsErrorContext]> = [];

@Injectable()
class AllQueuesErrors {
  @OnSqsError()
  onError(_error: unknown, context: SqsErrorContext): void {
    errorLog.push(['all queues', this, context]);
  }
}

@Injectable()
class OrderErrors {
  @OnSqsError('orders')
  onError(_error: unknown, context: SqsErrorContext): void {
    errorLog.push(['orders 1', this, context]);
  }

  @OnSqsError('sms')
  onSmsError(_error: unknown, context: SqsErrorContext): void {
    errorLog.push(['sms', this, context]);
  }
}

@Injectable()
class MoreOrderErrors {
  @OnSqsError('orders')
  async onError(_error: unknown, context: SqsErrorContext): Promise<void> {
    errorLog.push(['orders 2', this, context]);
  }
}

describe('SqsModule listeners', () => {
  let app: INestApplicationContext | undefined;
  let sqs: ReturnType<typeof fakeSqs>;

  beforeEach(() => {
    sqs = fakeSqs();
    errorLog.length = 0;
  });
  afterEach(async () => {
    await app?.close();
    app = undefined;
  });

  function moduleOptions(overrides: Partial<SqsModuleOptions> = {}): SqsModuleOptions {
    return {
      client: sqs.client,
      queues: { orders: { url: ORDERS }, sms: { url: SMS } },
      ...overrides,
    };
  }

  async function boot(
    providers: Provider[],
    sqsModule: DynamicModule = SqsModule.forRoot(moduleOptions()),
    logger: LoggerService | false = false,
  ): Promise<INestApplicationContext> {
    @Module({ providers })
    class ListenersModule {}
    @Module({ imports: [sqsModule, ListenersModule] })
    class AppModule {}
    app = await NestFactory.createApplicationContext(AppModule, { logger, abortOnError: false });
    return app;
  }

  it('polls each listened queue with its URL, client and listener options, and deletes processed messages', async () => {
    const smsClient = fakeSqs();
    sqs.reply(ORDERS, message(1));
    const context = await boot(
      [OrderListener, SmsListener],
      SqsModule.forRoot(
        moduleOptions({
          queues: {
            orders: { url: ORDERS },
            sms: { url: SMS, client: smsClient.client },
            idle: { url: undefined, enabled: false },
          },
        }),
      ),
    );

    await vi.waitFor(() => expect(sqs.deletes).toHaveLength(1));
    expect(sqs.receives[0]?.input).toStrictEqual({
      QueueUrl: ORDERS,
      MaxNumberOfMessages: 1,
      WaitTimeSeconds: 20,
      AttributeNames: ['All'],
      MessageSystemAttributeNames: ['All'],
      MessageAttributeNames: ['All'],
    });
    expect(smsClient.receives.map(({ input }) => input)).toStrictEqual([
      {
        QueueUrl: SMS,
        MaxNumberOfMessages: 5,
        WaitTimeSeconds: 10,
        VisibilityTimeout: 60,
        AttributeNames: ['All'],
        MessageSystemAttributeNames: ['All'],
        MessageAttributeNames: ['All'],
      },
    ]);
    expect(sqs.receives.every(({ input }) => input.QueueUrl === ORDERS)).toBe(true);
    expect(context.get(OrderListener).received).toEqual([
      expect.objectContaining({ id: 'm-1', body: { id: 1 }, queue: 'orders' }),
    ]);
    expect(sqs.deletes).toEqual([{ QueueUrl: ORDERS, ReceiptHandle: 'r-1' }]);
  });

  it('forRootAsync polls the URL of an injected config', async () => {
    await boot(
      [OrderListener],
      SqsModule.forRootAsync({
        imports: [ConfigModule],
        inject: [CONFIG],
        useFactory: (url: string) => moduleOptions({ queues: { orders: { url } } }),
      }),
    );

    expect(sqs.receives.map(({ input }) => input.QueueUrl)).toEqual([ORDERS]);
  });

  it('starts after the onModuleInit of every module', async () => {
    const receivesAtInit: number[] = [];
    @Injectable()
    class InitProbe implements OnModuleInit {
      async onModuleInit(): Promise<void> {
        await new Promise((resolve) => setTimeout(resolve, 10));
        receivesAtInit.push(sqs.receives.length);
      }
    }

    await boot([OrderListener, InitProbe]);

    expect(receivesAtInit).toEqual([0]);
    expect(sqs.receives).toHaveLength(1);
  });

  it('skips a listener on a disabled queue, even without URL', async () => {
    await boot(
      [OrderListener],
      SqsModule.forRoot(moduleOptions({ queues: { orders: { url: undefined, enabled: false } } })),
    );

    expect(sqs.receives).toEqual([]);
  });

  describe('fails at startup, before polling any queue', () => {
    @Injectable()
    class UnknownQueueListener {
      @SqsListener('ordres')
      handle(_message: SqsMessage): void {}
    }

    @Injectable()
    class UnknownQueueErrors {
      @OnSqsError('ordres')
      onError(_error: unknown, _context: SqsErrorContext): void {}
    }

    @Injectable()
    class SecondOrderListener {
      @SqsListener('orders')
      handle(_message: SqsMessage): void {}
    }

    @Injectable({ scope: Scope.REQUEST })
    class RequestScopedListener {
      @SqsListener('sms')
      handle(_message: SqsMessage): void {}
    }

    @Injectable({ scope: Scope.TRANSIENT })
    class TransientErrors {
      @OnSqsError()
      onError(_error: unknown, _context: SqsErrorContext): void {}
    }

    @Injectable()
    class InvalidOptionsListener {
      @SqsListener('sms', { batchSize: 11 })
      handle(_message: SqsMessage): void {}
    }

    it.each<[string, Provider, string, SqsModuleOptions['queues']?]>([
      [
        'a listener on an unknown queue',
        UnknownQueueListener,
        'UnknownQueueListener.handle: @SqsListener on SQS queue "ordres": the queue is not in SqsModuleOptions.queues',
      ],
      [
        'an error handler on an unknown queue',
        UnknownQueueErrors,
        'UnknownQueueErrors.onError: @OnSqsError on SQS queue "ordres": the queue is not in SqsModuleOptions.queues',
      ],
      [
        'two listeners on one queue',
        SecondOrderListener,
        'SQS queue "orders" has two listeners: OrderListener.handle and SecondOrderListener.handle',
      ],
      [
        'a listener on a request-scoped provider',
        RequestScopedListener,
        'RequestScopedListener.handle: @SqsListener on SQS queue "sms" must be on a singleton provider, not a request-scoped or transient one',
      ],
      [
        'an error handler on a transient provider',
        TransientErrors,
        'TransientErrors.onError: @OnSqsError on all SQS queues must be on a singleton provider, not a request-scoped or transient one',
      ],
      [
        'invalid listener options',
        InvalidOptionsListener,
        'InvalidOptionsListener.handle: Listener of SQS queue "sms": batchSize must be an integer from 1 to 10, got 11',
      ],
      [
        'invalid listener options on a disabled queue',
        InvalidOptionsListener,
        'InvalidOptionsListener.handle: Listener of SQS queue "sms": batchSize must be an integer from 1 to 10, got 11',
        { orders: { url: ORDERS }, sms: { url: undefined, enabled: false } },
      ],
      [
        'an enabled queue with a listener and no URL',
        SmsListener,
        'SmsListener.handle: SQS queue "sms" has no URL',
        { orders: { url: ORDERS }, sms: { url: undefined } },
      ],
      [
        'an enabled queue without listener and no URL',
        SmsListener,
        'SQS queue "billing" has no URL',
        { orders: { url: ORDERS }, sms: { url: SMS }, billing: { url: undefined } },
      ],
    ])('on %s', async (_label, provider, reason, queues) => {
      const sqsModule = SqsModule.forRoot(moduleOptions(queues ? { queues } : {}));

      await expect(boot([OrderListener, provider], sqsModule)).rejects.toThrow(
        new SqsConfigurationError(reason),
      );
      expect(sqs.receives).toEqual([]);
    });

    it('also with startListeners: false', async () => {
      const sqsModule = SqsModule.forRoot(moduleOptions({ startListeners: false }));

      await expect(boot([OrderListener, SecondOrderListener], sqsModule)).rejects.toThrow(
        SqsConfigurationError,
      );
    });

    // setTimeout would run these after 1 ms and release in-flight messages at once.
    it.each([Number.POSITIVE_INFINITY, 2 ** 31, -1, 1.5, Number.NaN])(
      'on shutdownTimeoutMs %d, also with startListeners: false',
      async (shutdownTimeoutMs) => {
        for (const startListeners of [true, false]) {
          const sqsModule = SqsModule.forRoot(moduleOptions({ shutdownTimeoutMs, startListeners }));

          await expect(boot([OrderListener], sqsModule)).rejects.toThrow(
            new SqsConfigurationError(
              `SqsModuleOptions.shutdownTimeoutMs must be an integer from 0 to 2147483647, got ${shutdownTimeoutMs}`,
            ),
          );
        }
        expect(sqs.receives).toEqual([]);
      },
    );
  });

  it.each([
    [undefined, 20_000],
    [0, 0],
    [2_147_483_647, 2_147_483_647],
  ])(
    'with shutdownTimeoutMs %s, stops pollers within %d ms',
    async (shutdownTimeoutMs, expected) => {
      const stop = vi.spyOn(QueuePoller.prototype, 'stop');
      onTestFinished(() => stop.mockRestore());
      const context = await boot(
        [OrderListener],
        SqsModule.forRoot(
          moduleOptions(shutdownTimeoutMs === undefined ? {} : { shutdownTimeoutMs }),
        ),
      );

      await context.close();
      app = undefined;

      expect(stop).toHaveBeenCalledExactlyOnceWith(expected);
    },
  );

  it('with startListeners: false, receives nothing', async () => {
    await boot([OrderListener], SqsModule.forRoot(moduleOptions({ startListeners: false })));
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(sqs.receives).toEqual([]);
  });

  it('calls the queue error handlers, then the global ones, each on its own instance', async () => {
    const context = await boot([AllQueuesErrors, OrderErrors, OrderListener, MoreOrderErrors]);
    context.get(OrderListener).failWith = new Error('boom');
    sqs.reply(ORDERS, message(1));

    await vi.waitFor(() => expect(errorLog).toHaveLength(3));

    expect(errorLog).toEqual([
      ['orders 1', context.get(OrderErrors), expect.objectContaining({ kind: 'handler' })],
      ['orders 2', context.get(MoreOrderErrors), expect.objectContaining({ kind: 'handler' })],
      ['all queues', context.get(AllQueuesErrors), expect.objectContaining({ kind: 'handler' })],
    ]);
    expect(sqs.deletes).toEqual([]);
  });

  it('calls the method found on the instance at delivery, not the one at startup', async () => {
    const context = await boot([OrderListener]);
    const listener = context.get(OrderListener);
    const replaced = vi.fn();
    listener.handle = replaced;

    sqs.reply(ORDERS, message(1));
    await vi.waitFor(() => expect(sqs.deletes).toHaveLength(1));

    expect(replaced).toHaveBeenCalledWith(expect.objectContaining({ id: 'm-1' }));
    expect(listener.received).toEqual([]);
  });

  it('logs errors without handler through the Nest Logger, and a throwing logger does not stop polling', async () => {
    const logger: LoggerService = {
      log: vi.fn(),
      warn: vi.fn(),
      error: vi.fn(() => {
        throw new Error('logger down');
      }),
    };
    const context = await boot([OrderListener], undefined, logger);
    const listener = context.get(OrderListener);
    listener.failWith = new Error('boom');
    sqs.reply(ORDERS, message(1));
    await vi.waitFor(() => expect(listener.received).toHaveLength(1));
    sqs.reply(ORDERS, message(2));

    await vi.waitFor(() => expect(listener.received).toHaveLength(2));

    expect(logger.error).toHaveBeenCalledWith(
      'SQS handler error on queue "orders"',
      expect.stringContaining('Error: boom'),
      'SqsModule',
    );
    expect(sqs.receives.length).toBeGreaterThanOrEqual(3);
  });

  describe('app.close()', () => {
    it('aborts a pending long poll at once', async () => {
      const context = await boot([OrderListener]);
      await vi.waitFor(() => expect(sqs.receives).toHaveLength(1));

      const closing = Date.now();
      await context.close();
      app = undefined;

      expect(Date.now() - closing).toBeLessThan(500);
      expect(sqs.receives[0]?.signal?.aborted).toBe(true);
      expect(sqs.receives).toHaveLength(1);
    });

    it('drains in-flight messages before other providers shut down', async () => {
      const seen: Array<[string, number]> = [];
      @Injectable()
      class ShutdownProbe implements BeforeApplicationShutdown, OnApplicationShutdown {
        beforeApplicationShutdown(): void {
          seen.push(['beforeApplicationShutdown', sqs.deletes.length]);
        }
        onApplicationShutdown(): void {
          seen.push(['onApplicationShutdown', sqs.deletes.length]);
        }
      }
      const running = deferred();
      const context = await boot([OrderListener, ShutdownProbe]);
      const listener = context.get(OrderListener);
      listener.running = running.promise;
      sqs.reply(ORDERS, message(1));
      await vi.waitFor(() => expect(listener.received).toHaveLength(1));

      const closed = context.close();
      app = undefined;
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(seen).toEqual([]);
      running.resolve();
      await closed;

      expect(sqs.deletes).toEqual([{ QueueUrl: ORDERS, ReceiptHandle: 'r-1' }]);
      expect(seen).toEqual([
        ['beforeApplicationShutdown', 1],
        ['onApplicationShutdown', 1],
      ]);
    });
  });
});
