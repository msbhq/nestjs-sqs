import {
  type DynamicModule,
  type INestApplicationContext,
  Inject,
  Injectable,
  Module,
  type OnModuleInit,
  type Provider,
  Scope,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  type MessageConverter,
  OnSqsError,
  SqsConfigurationError,
  type SqsErrorContext,
  SqsListener,
  type SqsMessage,
  SqsMessageConversionError,
  SqsTemplate,
} from '../../src/index.js';
import { SqsTestHarness, SqsTestingModule } from '../../src/testing/index.js';

const textConverter: MessageConverter = {
  serialize: (payload) => `text:${String(payload)}`,
  deserialize: (body) => body,
};

@Injectable()
class OrderListener {
  readonly received: SqsMessage[] = [];
  failWith: Error | undefined;

  @SqsListener('orders')
  async handle(message: SqsMessage): Promise<void> {
    this.received.push(message);
    if (this.failWith) {
      throw this.failWith;
    }
  }
}

@Injectable()
class SmsListener {
  readonly received: SqsMessage[] = [];

  @SqsListener('sms')
  handle(message: SqsMessage): void {
    this.received.push(message);
  }
}

const errorLog: Array<[string, unknown, unknown, SqsErrorContext]> = [];

@Injectable()
class AllQueuesErrors {
  @OnSqsError()
  async onError(error: unknown, context: SqsErrorContext): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 5));
    errorLog.push(['all queues', this, error, context]);
  }
}

@Injectable()
class OrderErrors {
  @OnSqsError('orders')
  onError(error: unknown, context: SqsErrorContext): void {
    errorLog.push(['orders', this, error, context]);
  }
}

describe('SqsTestingModule', () => {
  let app: INestApplicationContext | undefined;
  beforeEach(() => {
    errorLog.length = 0;
  });
  afterEach(async () => {
    await app?.close();
    app = undefined;
  });

  async function boot(
    testingModule: DynamicModule,
    providers: Provider[] = [],
  ): Promise<{ template: SqsTemplate; harness: SqsTestHarness }> {
    @Module({ providers })
    class ListenersModule {}
    @Module({ imports: [testingModule, ListenersModule] })
    class AppModule {}
    app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false,
    });
    return { template: app.get(SqsTemplate), harness: app.get(SqsTestHarness) };
  }

  function get<T>(type: new (...args: never[]) => T): T {
    if (!app) {
      throw new Error('not booted');
    }
    return app.get(type);
  }

  it('records sent messages per queue, oldest first, with their JSON body', async () => {
    const { template, harness } = await boot(SqsTestingModule.forRoot());

    const result = await template.send('orders', { id: 1 }, { groupId: 'g' });
    const batch = await template.sendBatch('orders', [
      { payload: { id: 2 } },
      { payload: { id: 3 }, delaySeconds: 5 },
    ]);

    expect(result.messageId).toEqual(expect.any(String));
    expect(batch).toHaveLength(2);
    expect(harness.sent('orders')).toEqual([
      { payload: { id: 1 }, body: '{"id":1}', options: { groupId: 'g' } },
      { payload: { id: 2 }, body: '{"id":2}', options: {} },
      { payload: { id: 3 }, body: '{"id":3}', options: { delaySeconds: 5 } },
    ]);
    expect(harness.sent('sms')).toEqual([]);
  });

  it('rejects a payload the converter cannot serialize, as in production', async () => {
    const { template, harness } = await boot(SqsTestingModule.forRoot());

    await expect(template.send('orders', { amount: 1n })).rejects.toThrow(
      SqsMessageConversionError,
    );
    await expect(
      template.sendBatch('orders', [{ payload: { id: 1 } }, { payload: { amount: 1n } }]),
    ).rejects.toThrow(SqsMessageConversionError);
    expect(harness.sent('orders')).toEqual([]);
  });

  it('with queues, rejects unknown names and uses each queue converter', async () => {
    const { template, harness } = await boot(
      SqsTestingModule.forRoot({ queues: { orders: {}, sms: { converter: textConverter } } }),
    );

    await expect(template.send('order', { id: 1 })).rejects.toThrow(
      new SqsConfigurationError('Unknown SQS queue "order"'),
    );
    await template.send('sms', 'hello');

    expect(harness.sent('sms')).toEqual([{ payload: 'hello', body: 'text:hello', options: {} }]);
  });

  it('clear forgets sent messages, and only them', async () => {
    const { template, harness } = await boot(SqsTestingModule.forRoot(), [OrderListener]);
    await template.send('orders', { id: 1 });

    harness.clear();

    expect(harness.sent('orders')).toEqual([]);
    await harness.deliver('orders', { id: 2 });
    expect(get(OrderListener).received).toEqual([expect.objectContaining({ body: { id: 2 } })]);
  });

  describe('deliver', () => {
    const queues = { orders: {}, sms: { converter: textConverter } };

    it('passes the listener the message a receive would give, with the overrides', async () => {
      const { template, harness } = await boot(SqsTestingModule.forRoot({ queues }), [
        OrderListener,
        SmsListener,
      ]);
      const sentAt = new Date(1765450800000);
      const messageAttributes = { tenant: { DataType: 'String', StringValue: 'a' } };

      await harness.deliver(
        'orders',
        { id: 1 },
        {
          id: 'm-1',
          receiveCount: 3,
          sentAt,
          groupId: 'g',
          deduplicationId: 'd',
          messageAttributes,
        },
      );
      await harness.deliver('sms', 'hello');
      await template.send('orders', { id: 2 });

      expect(get(OrderListener).received).toStrictEqual([
        {
          id: 'm-1',
          body: { id: 1 },
          rawBody: '{"id":1}',
          queue: 'orders',
          receiveCount: 3,
          sentAt,
          groupId: 'g',
          deduplicationId: 'd',
          messageAttributes,
          raw: {
            MessageId: 'm-1',
            ReceiptHandle: expect.any(String),
            Body: '{"id":1}',
            Attributes: {
              ApproximateReceiveCount: '3',
              SentTimestamp: '1765450800000',
              MessageGroupId: 'g',
              MessageDeduplicationId: 'd',
            },
            MessageAttributes: messageAttributes,
          },
        },
      ]);
      expect(get(SmsListener).received).toEqual([
        expect.objectContaining({ body: 'text:hello', rawBody: 'text:hello', queue: 'sms' }),
      ]);
      expect(harness.sent('orders')).toEqual([
        { payload: { id: 2 }, body: '{"id":2}', options: {} },
      ]);
    });

    it('defaults to a new ID, a first receive and the current time', async () => {
      const { harness } = await boot(SqsTestingModule.forRoot(), [OrderListener]);
      const before = Date.now();

      await harness.deliver('orders', { id: 1 });
      await harness.deliver('orders', { id: 2 });

      const [first, second] = get(OrderListener).received;
      expect(first).toMatchObject({ receiveCount: 1, messageAttributes: {} });
      expect(first?.id).toMatch(/^[0-9a-f-]{36}$/);
      expect(first?.id).not.toBe(second?.id);
      expect(first?.sentAt.getTime()).toBeGreaterThanOrEqual(before);
      expect(first?.sentAt.getTime()).toBeLessThanOrEqual(Date.now());
      expect(first?.groupId).toBeUndefined();
      expect(first?.raw.Attributes).toStrictEqual({
        ApproximateReceiveCount: '1',
        SentTimestamp: String(first?.sentAt.getTime()),
      });
    });

    it('rejects with the listener error after the queue, then the global, error handlers ran', async () => {
      const { harness } = await boot(SqsTestingModule.forRoot(), [
        AllQueuesErrors,
        OrderErrors,
        OrderListener,
      ]);
      const error = new Error('boom');
      get(OrderListener).failWith = error;

      await expect(harness.deliver('orders', { id: 1 })).rejects.toBe(error);

      const context = {
        queue: 'orders',
        kind: 'handler',
        message: expect.objectContaining({ body: { id: 1 } }),
      };
      expect(errorLog).toEqual([
        ['orders', get(OrderErrors), error, context],
        ['all queues', get(AllQueuesErrors), error, context],
      ]);
    });

    it('rejects with a conversion error after the error handlers ran', async () => {
      const failure = new SqsMessageConversionError('bad body');
      const converter: MessageConverter = {
        serialize: (payload) => String(payload),
        deserialize: () => {
          throw failure;
        },
      };
      const { harness } = await boot(
        SqsTestingModule.forRoot({ queues: { orders: { converter } } }),
        [AllQueuesErrors, OrderListener],
      );

      await expect(harness.deliver('orders', 'x')).rejects.toBe(failure);

      expect(errorLog).toEqual([
        [
          'all queues',
          get(AllQueuesErrors),
          failure,
          {
            queue: 'orders',
            kind: 'conversion',
            message: expect.objectContaining({ body: undefined, rawBody: 'x' }),
          },
        ],
      ]);
      expect(get(OrderListener).received).toEqual([]);
    });

    it('rejects a body the converter cannot serialize, without calling the listener', async () => {
      const { harness } = await boot(SqsTestingModule.forRoot(), [AllQueuesErrors, OrderListener]);

      await expect(harness.deliver('orders', { amount: 1n })).rejects.toThrow(
        SqsMessageConversionError,
      );

      expect(get(OrderListener).received).toEqual([]);
      expect(errorLog).toEqual([]);
    });

    it('calls a spy set on the listener after bootstrap', async () => {
      const { harness } = await boot(SqsTestingModule.forRoot(), [OrderListener]);
      const listener = get(OrderListener);
      const spy = vi.spyOn(listener, 'handle').mockResolvedValue();

      await harness.deliver('orders', { id: 1 });

      expect(spy).toHaveBeenCalledWith(expect.objectContaining({ body: { id: 1 } }));
      expect(listener.received).toEqual([]);
    });

    it('rejects a queue without listener, or unknown when queues are given', async () => {
      const { harness } = await boot(SqsTestingModule.forRoot({ queues }), [OrderListener]);

      await expect(harness.deliver('sms', 'hello')).rejects.toThrow(
        new SqsConfigurationError('SQS queue "sms" has no @SqsListener'),
      );
      await expect(harness.deliver('order', {})).rejects.toThrow(
        new SqsConfigurationError('Unknown SQS queue "order"'),
      );
    });

    it('accepts any queue name when queues are not given', async () => {
      @Injectable()
      class AnyQueueListener {
        readonly received: SqsMessage[] = [];

        @SqsListener('anything')
        handle(message: SqsMessage): void {
          this.received.push(message);
        }
      }
      const { harness } = await boot(SqsTestingModule.forRoot(), [AnyQueueListener]);

      await harness.deliver('anything', { id: 1 });

      expect(get(AnyQueueListener).received).toEqual([
        expect.objectContaining({ body: { id: 1 } }),
      ]);
    });

    it('rejects before the application bootstrap', async () => {
      const rejections: unknown[] = [];
      @Injectable()
      class EarlyDelivery implements OnModuleInit {
        constructor(@Inject(SqsTestHarness) private readonly harness: SqsTestHarness) {}

        async onModuleInit(): Promise<void> {
          await this.harness.deliver('orders', {}).catch((error: unknown) => {
            rejections.push(error);
          });
        }
      }

      await boot(SqsTestingModule.forRoot(), [OrderListener, EarlyDelivery]);

      expect(rejections).toEqual([
        new SqsConfigurationError(
          'SqsTestHarness.deliver runs after the application bootstrap: call init() on the testing module',
        ),
      ]);
      expect(get(OrderListener).received).toEqual([]);
    });
  });

  describe('fails at bootstrap, as SqsModule does, on', () => {
    @Injectable()
    class UnknownQueueListener {
      @SqsListener('ordres')
      handle(_message: SqsMessage): void {}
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

    @Injectable()
    class OversizedBatchListener {
      @SqsListener('sms', { batchSize: 11 })
      handle(_message: SqsMessage): void {}
    }

    it.each<[string, Provider, string]>([
      [
        'listener options out of range',
        OversizedBatchListener,
        'OversizedBatchListener.handle: Listener of SQS queue "sms": batchSize must be an integer from 1 to 10, got 11',
      ],
      [
        'a listener on a queue not in queues',
        UnknownQueueListener,
        'UnknownQueueListener.handle: @SqsListener on SQS queue "ordres": the queue is not in SqsModuleOptions.queues',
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
    ])('%s', async (_label, provider, reason) => {
      await expect(
        boot(SqsTestingModule.forRoot({ queues: { orders: {}, sms: {} } }), [
          OrderListener,
          provider,
        ]),
      ).rejects.toThrow(new SqsConfigurationError(reason));
    });
  });
});
