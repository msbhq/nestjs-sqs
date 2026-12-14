import { SQSClient } from '@aws-sdk/client-sqs';
import { describe, expect, it } from 'vitest';
import { resolveQueue } from '../../src/core/queue-registry.js';
import {
  JsonMessageConverter,
  type MessageConverter,
  SqsConfigurationError,
} from '../../src/index.js';

describe('resolveQueue', () => {
  const defaultClient = new SQSClient({ region: 'eu-west-1' });
  const ownClient = new SQSClient({ region: 'us-east-1' });
  const textConverter: MessageConverter = {
    serialize: (payload) => String(payload),
    deserialize: (body) => body,
  };
  const queues = {
    orders: { url: 'https://sqs/orders' },
    sms: { url: 'https://sqs/sms', client: ownClient, converter: textConverter },
    paused: { url: 'https://sqs/paused', enabled: false },
    unset: { url: undefined },
  };

  it('uses the default client and JSON unless the queue has its own', () => {
    expect(resolveQueue(queues, 'orders', defaultClient)).toEqual({
      name: 'orders',
      url: 'https://sqs/orders',
      client: defaultClient,
      converter: expect.any(JsonMessageConverter),
    });
    const sms = resolveQueue(queues, 'sms', defaultClient);
    expect(sms.client).toBe(ownClient);
    expect(sms.converter).toBe(textConverter);
  });

  it.each([
    ['missing', 'Unknown SQS queue "missing"'],
    ['toString', 'Unknown SQS queue "toString"'],
    ['paused', 'SQS queue "paused" is disabled'],
    ['unset', 'SQS queue "unset" has no URL'],
  ])('rejects %s', (name, message) => {
    expect(() => resolveQueue(queues, name, defaultClient)).toThrow(
      new SqsConfigurationError(message),
    );
  });
});
