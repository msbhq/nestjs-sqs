import { GetQueueAttributesCommand } from '@aws-sdk/client-sqs';
import { type INestApplicationContext, Injectable, Module, type Provider } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest';
import {
  OnSqsError,
  type SqsErrorContext,
  SqsListener,
  type SqsListenerOptions,
  type SqsMessage,
  SqsModule,
  SqsTemplate,
} from '../../src/index.js';
import { client, createQueue, deleteQueue } from './elasticmq.js';

const queues: string[] = [];

async function queue(prefix: string): Promise<string> {
  const url = await createQueue(prefix);
  queues.push(url);
  return url;
}

async function messageCounts(url: string) {
  const { Attributes } = await client.send(
    new GetQueueAttributesCommand({
      QueueUrl: url,
      AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
    }),
  );
  return Attributes;
}

type Handle = (message: SqsMessage) => unknown;

/** A listener on queue `it` that delegates to `handle`, and records its errors. */
function listenerOn(options: SqsListenerOptions, handle: Handle) {
  @Injectable()
  class ItListener {
    readonly errors: Array<[unknown, SqsErrorContext]> = [];

    @SqsListener('it', options)
    handle(message: SqsMessage): unknown {
      return handle(message);
    }

    @OnSqsError('it')
    onError(error: unknown, context: SqsErrorContext): void {
      this.errors.push([error, context]);
    }
  }
  return ItListener;
}

describe('SqsModule on ElasticMQ', () => {
  let app: INestApplicationContext | undefined;
  afterEach(async () => {
    await app?.close();
    app = undefined;
  });
  afterAll(() => Promise.all(queues.map(deleteQueue)));

  async function boot(url: string, listener: Provider): Promise<INestApplicationContext> {
    @Module({
      imports: [SqsModule.forRoot({ client, queues: { it: { url } } })],
      providers: [listener],
    })
    class AppModule {}
    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    return app;
  }

  it('consumes and deletes a message sent with SqsTemplate', async () => {
    const url = await queue('module');
    const received: SqsMessage[] = [];
    const context = await boot(
      url,
      listenerOn({}, (message) => received.push(message)),
    );

    await context.get(SqsTemplate).send('it', { id: 1 });
    await vi.waitFor(() => expect(received).toHaveLength(1), { timeout: 10_000 });
    await context.close();
    app = undefined;

    expect(received[0]).toMatchObject({ body: { id: 1 }, queue: 'it', receiveCount: 1 });
    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });

  it('passes a listener error to @OnSqsError and keeps the message, so it comes back', async () => {
    const url = await queue('module-retry');
    const receiveCounts: number[] = [];
    const Listener = listenerOn({ visibilityTimeout: 1 }, (message) => {
      receiveCounts.push(message.receiveCount);
      if (message.receiveCount === 1) {
        throw new Error('boom');
      }
    });
    const context = await boot(url, Listener);

    await context.get(SqsTemplate).send('it', { id: 1 });
    await vi.waitFor(() => expect(receiveCounts).toHaveLength(2), { timeout: 10_000 });
    await context.close();
    app = undefined;

    expect(receiveCounts).toEqual([1, 2]);
    expect(context.get(Listener).errors).toEqual([
      [new Error('boom'), expect.objectContaining({ queue: 'it', kind: 'handler' })],
    ]);
    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });

  it('app.close() resolves at once during a 20-second long poll', async () => {
    const url = await queue('module-idle');
    const context = await boot(
      url,
      listenerOn({ waitTimeSeconds: 20 }, () => undefined),
    );
    await new Promise((resolve) => setTimeout(resolve, 500));

    const closing = Date.now();
    await context.close();
    app = undefined;

    expect(Date.now() - closing).toBeLessThan(2_000);
  });

  it('app.close() waits for the message in progress and deletes it', async () => {
    const url = await queue('module-drain');
    let finish!: () => void;
    const running = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let started = false;
    const context = await boot(
      url,
      listenerOn({}, () => {
        started = true;
        return running;
      }),
    );
    await context.get(SqsTemplate).send('it', { id: 1 });
    await vi.waitFor(() => expect(started).toBe(true), { timeout: 10_000 });

    let closed = false;
    const closing = context.close().then(() => {
      closed = true;
    });
    app = undefined;
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(closed).toBe(false);
    finish();
    await closing;

    expect(await messageCounts(url)).toMatchObject({
      ApproximateNumberOfMessages: '0',
      ApproximateNumberOfMessagesNotVisible: '0',
    });
  });
});
