import { describe, expect, it } from 'vitest';
import {
  SqsConfigurationError,
  SqsMessageConversionError,
  SqsSendBatchError,
} from '../../src/index.js';

describe('errors', () => {
  it.each([
    [SqsConfigurationError, 'SqsConfigurationError'],
    [SqsMessageConversionError, 'SqsMessageConversionError'],
  ])('%o has its own name', (ErrorClass, name) => {
    const error = new ErrorClass('boom', { cause: 'root' });

    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject({ name, message: 'boom', cause: 'root' });
  });

  it('SqsSendBatchError carries the sent and failed entries', () => {
    const successful = [{ index: 0, messageId: 'm-0' }];
    const failed = [{ index: 1, code: 'InvalidParameterValue', senderFault: true }];

    const error = new SqsSendBatchError('1 of 2 entries failed', successful, failed);

    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject({ name: 'SqsSendBatchError', successful, failed });
  });
});
