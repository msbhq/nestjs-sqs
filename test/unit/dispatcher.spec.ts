import type { Message } from '@aws-sdk/client-sqs';
import { describe, expect, it, vi } from 'vitest';
import { Dispatcher } from '../../src/core/dispatcher.js';
import { ErrorReporter } from '../../src/core/error-reporter.js';
import type { SqsErrorHandlerMethod } from '../../src/core/listener.js';
import type { SqsLogger } from '../../src/core/logger.js';
import {
  JsonMessageConverter,
  type MessageConverter,
  type SqsMessage,
  SqsMessageConversionError,
} from '../../src/index.js';

const raw: Message = {
  MessageId: 'm-1',
  ReceiptHandle: 'r-1',
  Body: '{"id":1}',
  Attributes: {
    ApproximateReceiveCount: '3',
    SentTimestamp: '1765450800000',
    MessageGroupId: 'g-1',
    MessageDeduplicationId: 'd-1',
  },
  MessageAttributes: { kind: { DataType: 'String', StringValue: 'sms' } },
};

function setup(
  invoke: (message: SqsMessage) => unknown,
  handlers: SqsErrorHandlerMethod[] = [],
  converter: MessageConverter = new JsonMessageConverter(),
): { dispatcher: Dispatcher; logger: SqsLogger } {
  const logger: SqsLogger = { error: vi.fn(), warn: vi.fn() };
  const dispatcher = new Dispatcher({
    queue: 'orders',
    converter,
    invoke,
    errorReporter: new ErrorReporter(handlers, logger),
  });
  return { dispatcher, logger };
}

describe('Dispatcher', () => {
  it('passes the converted message to the listener and asks to delete it', async () => {
    const invoke = vi.fn();
    const onError = vi.fn();
    const { dispatcher } = setup(invoke, [onError]);

    const message: SqsMessage = {
      id: 'm-1',
      body: { id: 1 },
      rawBody: '{"id":1}',
      queue: 'orders',
      receiveCount: 3,
      sentAt: new Date(1765450800000),
      groupId: 'g-1',
      deduplicationId: 'd-1',
      messageAttributes: { kind: { DataType: 'String', StringValue: 'sms' } },
      raw,
    };

    expect(await dispatcher.dispatch(raw)).toEqual({ ok: true, message });

    expect(invoke).toHaveBeenCalledWith(message);
    expect(onError).not.toHaveBeenCalled();
  });

  it('defaults the fields of a message without attributes', async () => {
    const invoke = vi.fn();
    const text: MessageConverter = { serialize: String, deserialize: (body) => body };
    const { dispatcher } = setup(invoke, [], text);
    const before = Date.now();

    await dispatcher.dispatch({ MessageId: 'm-2' });

    const message: SqsMessage = invoke.mock.calls[0]?.[0];
    expect(message).toEqual({
      id: 'm-2',
      body: '',
      rawBody: '',
      queue: 'orders',
      receiveCount: 1,
      sentAt: expect.any(Date),
      groupId: undefined,
      deduplicationId: undefined,
      messageAttributes: {},
      raw: { MessageId: 'm-2' },
    });
    expect(message.sentAt.getTime()).toBeGreaterThanOrEqual(before);
  });

  it('keeps a message that cannot be converted and reports it without body', async () => {
    const invoke = vi.fn();
    const onError = vi.fn();
    const { dispatcher } = setup(invoke, [onError]);
    const invalid = { ...raw, Body: '{not json' };

    const result = await dispatcher.dispatch(invalid);

    expect(result).toEqual({
      ok: false,
      kind: 'conversion',
      error: expect.any(SqsMessageConversionError),
    });
    expect(invoke).not.toHaveBeenCalled();
    expect(onError).toHaveBeenCalledWith(result.ok ? undefined : result.error, {
      queue: 'orders',
      kind: 'conversion',
      message: expect.objectContaining({ id: 'm-1', body: undefined, rawBody: '{not json' }),
    });
  });

  it.each([
    [
      'throws',
      (error: Error) => () => {
        throw error;
      },
    ],
    ['rejects', (error: Error) => () => Promise.reject(error)],
  ])('keeps the message when the listener %s and reports the error', async (_label, listener) => {
    const error = new Error('boom');
    const onError = vi.fn();
    const { dispatcher } = setup(listener(error), [onError]);

    expect(await dispatcher.dispatch(raw)).toEqual({ ok: false, kind: 'handler', error });

    expect(onError).toHaveBeenCalledWith(error, {
      queue: 'orders',
      kind: 'handler',
      message: expect.objectContaining({ id: 'm-1', body: { id: 1 } }),
    });
  });

  it('runs error handlers in order, each after the previous one, before it resolves', async () => {
    const calls: string[] = [];
    const slow = async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      calls.push('slow');
    };
    const fast = () => {
      calls.push('fast');
    };
    const { dispatcher } = setup(() => Promise.reject(new Error('boom')), [slow, fast]);

    await dispatcher.dispatch(raw);

    expect(calls).toEqual(['slow', 'fast']);
  });

  it('logs an error handler that throws or rejects and still runs the next one', async () => {
    const thrown = new Error('handler threw');
    const rejected = new Error('handler rejected');
    const last = vi.fn();
    const { dispatcher, logger } = setup(
      () => Promise.reject(new Error('boom')),
      [
        () => {
          throw thrown;
        },
        () => Promise.reject(rejected),
        last,
      ],
    );

    expect(await dispatcher.dispatch(raw)).toMatchObject({ ok: false, kind: 'handler' });

    expect(last).toHaveBeenCalledOnce();
    expect(logger.error).toHaveBeenCalledTimes(2);
    expect(logger.error).toHaveBeenNthCalledWith(
      1,
      'SQS error handler failed on handler error of queue "orders"',
      thrown,
    );
    expect(logger.error).toHaveBeenNthCalledWith(
      2,
      'SQS error handler failed on handler error of queue "orders"',
      rejected,
    );
  });

  it('logs the error when there is no error handler', async () => {
    const error = new Error('boom');
    const { dispatcher, logger } = setup(() => Promise.reject(error));

    await dispatcher.dispatch(raw);

    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      'SQS handler error on queue "orders"',
      error,
    );
  });
});
