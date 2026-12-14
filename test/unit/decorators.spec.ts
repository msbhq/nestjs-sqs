import { Reflector } from '@nestjs/core';
import { describe, expect, it } from 'vitest';
import {
  OnSqsError,
  SqsConfigurationError,
  type SqsErrorContext,
  SqsListener,
  type SqsMessage,
} from '../../src/index.js';
import { SQS_ERROR_HANDLER_METADATA, SQS_LISTENER_METADATA } from '../../src/nest/tokens.js';

class Handler {
  @SqsListener('orders')
  async onOrder(_message: SqsMessage<{ id: string }>): Promise<void> {}

  @SqsListener('sms', { batchSize: 10, waitTimeSeconds: 5 })
  onSms(_message: SqsMessage): void {}

  @OnSqsError('orders')
  onOrderError(_error: unknown, _context: SqsErrorContext): void {}

  @OnSqsError()
  async onAnyError(_error: unknown, _context: SqsErrorContext): Promise<void> {}
}

describe('decorators', () => {
  const reflector = new Reflector();

  it('@SqsListener stores the queue and options on the method', () => {
    expect(reflector.get(SQS_LISTENER_METADATA, Handler.prototype.onOrder)).toEqual({
      queue: 'orders',
      options: {},
    });
    expect(reflector.get(SQS_LISTENER_METADATA, Handler.prototype.onSms)).toEqual({
      queue: 'sms',
      options: { batchSize: 10, waitTimeSeconds: 5 },
    });
  });

  it('@OnSqsError stores the queue, or none for all queues', () => {
    expect(reflector.get(SQS_ERROR_HANDLER_METADATA, Handler.prototype.onOrderError)).toEqual({
      queue: 'orders',
    });
    expect(reflector.get(SQS_ERROR_HANDLER_METADATA, Handler.prototype.onAnyError)).toEqual({});
  });

  it('leaves other methods untouched', () => {
    expect(reflector.get(SQS_LISTENER_METADATA, Handler.prototype.onOrderError)).toBeUndefined();
    expect(reflector.get(SQS_ERROR_HANDLER_METADATA, Handler.prototype.onOrder)).toBeUndefined();
  });

  it('throws when a method has the same decorator twice', () => {
    expect(() => {
      class TwoQueues {
        @SqsListener('a')
        @SqsListener('b')
        onMessage(_message: SqsMessage): void {}
      }
      return TwoQueues;
    }).toThrow(new SqsConfigurationError('TwoQueues.onMessage has @SqsListener twice'));

    expect(() => {
      class TwoErrorHandlers {
        @OnSqsError('a')
        @OnSqsError('b')
        onError(_error: unknown, _context: SqsErrorContext): void {}
      }
      return TwoErrorHandlers;
    }).toThrow(new SqsConfigurationError('TwoErrorHandlers.onError has @OnSqsError twice'));
  });

  it('rejects methods with the wrong signature at compile time', () => {
    class Wrong {
      // @ts-expect-error a listener takes an SqsMessage
      @SqsListener('orders')
      onOrder(_id: number): void {}

      // @ts-expect-error an error handler takes (error, context)
      @OnSqsError()
      onError(_context: string): void {}
    }
    expect(Wrong).toBeDefined();
  });
});
