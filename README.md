# @msbhq/nestjs-sqs

Amazon SQS listeners and sender for [NestJS](https://nestjs.com) 11 and 12. No dependencies beyond
Nest and the AWS SDK.

> **Status: pre-release.** 0.1.0 is not published yet. Do not use it in production before 0.1.0.

## What it does

- **Listens** with `@SqsListener('queue')`: long polling, up to 10 messages per poll. A message is
  deleted when its listener succeeds and kept when it throws, so SQS retries it and, with a redrive
  policy, moves it to your dead-letter queue.
- **Reports errors** to `@OnSqsError` methods: listener, conversion, receive and delete errors.
- **Keeps FIFO order**: the message groups of a poll run in parallel, the messages of one group one
  at a time, in order.
- **Sends** with `SqsTemplate.send` and `sendBatch`, including delay, FIFO group and deduplication
  IDs. `sendBatch` splits into requests of 10 messages and 1 MiB.
- **Converts** bodies to and from JSON, or with your own converter per queue.
- **Follows the Nest lifecycle**: listeners start after bootstrap and, on shutdown, finish their
  messages within `shutdownTimeoutMs` (default 20 s). Unfinished messages are made visible again
  for another instance.
- **Fails at startup** on a configuration error: unknown queue, two listeners on one queue,
  enabled queue without URL, options out of range.
- **Tests without AWS**: `SqsTestingModule` records what you send and `deliver()` runs a message
  through your listener in memory.
- Ships ES module and CommonJS builds. Node.js 22.12 or later.

## What it does not do

- **Create queues, dead-letter queues or redrive policies.** Configure them in AWS.
- **Move failed messages to a dead-letter queue itself.** SQS does it from the redrive policy.
- **Deliver exactly once.** SQS delivers at least once: make your listeners idempotent.
- **Extend the visibility timeout while a listener runs** (not in 0.1). Set the visibility timeout
  above your longest listener.
- **Batch listeners, manual acknowledgement, a concurrency limit across polls** (not in 0.1).
- **Validate payloads.** `SqsMessage<T>` is a type, not a runtime check.
- **SNS, or a Nest microservices transport** (`@MessagePattern`).

## Install

```sh
npm install @msbhq/nestjs-sqs @aws-sdk/client-sqs
```

## Configure

```ts
import { SQSClient } from '@aws-sdk/client-sqs';
import { Module } from '@nestjs/common';
import { SqsModule } from '@msbhq/nestjs-sqs';

@Module({
  imports: [
    SqsModule.forRoot({
      client: new SQSClient({ region: 'eu-west-1' }),
      queues: {
        orders: { url: process.env.ORDERS_QUEUE_URL },
        invoices: { url: process.env.INVOICES_QUEUE_URL, enabled: false },
      },
    }),
  ],
  providers: [OrderEvents, OrderListener],
})
export class AppModule {}
```

| Option              | Default  | Description                                                                                                            |
| ------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------- |
| `client`            | required | The `SQSClient`. Your app creates it; the module never destroys it.                                                    |
| `queues`            | required | Queues by name: `{ url, client?, enabled?, converter? }`. `enabled: false` starts no listener and makes sending throw. |
| `startListeners`    | `true`   | `false` for apps that only send (CLI, batch).                                                                          |
| `shutdownTimeoutMs` | `20000`  | Time to finish in-flight messages on shutdown. Keep it below the kill delay of your platform (30 s on Kubernetes).     |

With injected configuration, use `forRootAsync`:

```ts
SqsModule.forRootAsync({
  imports: [ConfigModule],
  inject: [ConfigService],
  useFactory: (config: ConfigService) => ({
    client: new SQSClient({
      region: config.getOrThrow('AWS_REGION'),
      // Bounds the SQS calls made during shutdown. Keep it above the 20 s long poll.
      requestHandler: { requestTimeout: 25_000, throwOnRequestTimeout: true },
    }),
    queues: { orders: { url: config.get('ORDERS_QUEUE_URL') } },
  }),
});
```

## Produce

```ts
import { Inject, Injectable } from '@nestjs/common';
import { SqsTemplate } from '@msbhq/nestjs-sqs';

export interface OrderPlaced {
  orderId: string;
  customerId: string;
}

@Injectable()
export class OrderEvents {
  constructor(@Inject(SqsTemplate) private readonly sqs: SqsTemplate) {}

  async orderPlaced(event: OrderPlaced): Promise<void> {
    await this.sqs.send('orders', event, { delaySeconds: 10 });
  }
}
```

## Consume

```ts
import { Injectable, Logger } from '@nestjs/common';
import { OnSqsError, SqsErrorContext, SqsListener, SqsMessage } from '@msbhq/nestjs-sqs';

@Injectable()
export class OrderListener {
  private readonly logger = new Logger(OrderListener.name);

  @SqsListener('orders', { batchSize: 10 })
  async onOrderPlaced(message: SqsMessage<OrderPlaced>): Promise<void> {
    this.logger.log(`Order ${message.body.orderId}, attempt ${message.receiveCount}`);
    // Resolve: the message is deleted. Throw: SQS delivers it again.
  }

  @OnSqsError('orders')
  onError(error: unknown, context: SqsErrorContext): void {
    this.logger.error(`SQS ${context.kind} error on message ${context.message?.id}`, error);
  }
}
```

## Lifecycle

- **Startup.** The configuration is checked when the app bootstraps; an error stops the app before
  any message is received. Listeners then start in `onApplicationBootstrap`, after the
  `onModuleInit` of every module: put what listeners need in `onModuleInit`.
- **Shutdown.** Call `app.enableShutdownHooks()` in `main.ts`, so `SIGTERM` (Kubernetes, ECS) runs
  it. Receiving stops at once and no new message starts. In-flight messages get `shutdownTimeoutMs`
  to finish; the ones still running after that are made visible again for another instance.
- **Order.** This runs in the module's `onModuleDestroy`, after the `onModuleDestroy` of your
  modules. Close what listeners use, the `SQSClient` included, in `beforeApplicationShutdown` or
  `onApplicationShutdown`, not earlier.

## Test

```ts
import { Test } from '@nestjs/testing';
import { SqsTestHarness, SqsTestingModule } from '@msbhq/nestjs-sqs/testing';

const moduleRef = await Test.createTestingModule({
  imports: [SqsTestingModule.forRoot({ queues: { orders: {} } })],
  providers: [OrderEvents, OrderListener],
}).compile();
await moduleRef.init(); // runs the startup checks; deliver() needs it
const sqs = moduleRef.get(SqsTestHarness);

// What was sent
await moduleRef.get(OrderEvents).orderPlaced({ orderId: 'o1', customerId: 'c1' });
expect(sqs.sent('orders')).toHaveLength(1);

// A message received by the listener, in memory
await sqs.deliver('orders', { orderId: 'o1', customerId: 'c1' }, { receiveCount: 3 });
```

`SqsTestingModule` replaces `SqsModule`: nothing calls AWS and nothing polls. `sent()` returns the
payload, the serialized body and the options of each message. `deliver()` runs the queue's
converter, the listener and the `@OnSqsError` handlers as in production, then resolves, or rejects
with the listener's error.

## License

[MIT](LICENSE)
