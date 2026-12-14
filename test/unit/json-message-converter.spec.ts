import { describe, expect, it } from 'vitest';
import { JsonMessageConverter, SqsMessageConversionError } from '../../src/index.js';

describe('JsonMessageConverter', () => {
  const converter = new JsonMessageConverter();

  it('round-trips a JSON value', () => {
    const payload = { id: 1, tags: ['a'], nested: { ok: true } };

    const body = converter.serialize(payload);

    expect(body).toBe('{"id":1,"tags":["a"],"nested":{"ok":true}}');
    expect(converter.deserialize(body, { MessageId: 'm-1' })).toEqual(payload);
  });

  it('sends a string as is', () => {
    const body = converter.serialize('{"id":1}');

    expect(body).toBe('{"id":1}');
    expect(converter.deserialize(body, { MessageId: 'm-1' })).toEqual({ id: 1 });
  });

  it.each([
    ['undefined', undefined],
    ['a function', () => 1],
    ['a BigInt', 1n],
  ])('rejects %s on serialize', (_label, payload) => {
    expect(() => converter.serialize(payload)).toThrow(SqsMessageConversionError);
  });

  it('keeps the JSON error as cause on serialize', () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;

    const error = catchError(() => converter.serialize(cyclic));

    expect(error).toBeInstanceOf(SqsMessageConversionError);
    expect((error as Error).cause).toBeInstanceOf(TypeError);
  });

  it('names the message and keeps the cause on deserialize', () => {
    const error = catchError(() => converter.deserialize('{not json', { MessageId: 'm-2' }));

    expect(error).toBeInstanceOf(SqsMessageConversionError);
    expect(error).toMatchObject({
      name: 'SqsMessageConversionError',
      message: 'Body of message m-2 is not valid JSON',
    });
    expect((error as Error).cause).toBeInstanceOf(SyntaxError);
  });
});

function catchError(fn: () => unknown): unknown {
  try {
    fn();
  } catch (error) {
    return error;
  }
  throw new Error('Expected an error');
}
