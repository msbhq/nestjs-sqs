import type { Message } from '@aws-sdk/client-sqs';
import { SqsMessageConversionError } from './errors.js';

/** Converts payloads to message bodies and back. */
export interface MessageConverter {
  /**
   * @param payload The value given to `SqsTemplate.send`.
   * @returns The message body.
   * @throws SqsMessageConversionError If the payload cannot be serialized.
   */
  serialize(payload: unknown): string;
  /**
   * @param body The received message body.
   * @param message The AWS SDK message, to read attributes.
   * @returns The value passed as `SqsMessage.body`.
   * @throws SqsMessageConversionError If the body cannot be deserialized.
   */
  deserialize(body: string, message: Message): unknown;
}

/**
 * Default converter: `JSON.stringify` and `JSON.parse`.
 * A string payload is sent as is, so it must already be JSON text.
 */
export class JsonMessageConverter implements MessageConverter {
  /**
   * @param payload A string sent as is, or any JSON-serializable value.
   * @returns The message body.
   * @throws SqsMessageConversionError If the payload has no JSON form (`undefined`, a function, a BigInt, a cycle).
   */
  serialize(payload: unknown): string {
    if (typeof payload === 'string') {
      return payload;
    }
    let json: string | undefined;
    try {
      json = JSON.stringify(payload);
    } catch (error) {
      throw new SqsMessageConversionError('Payload is not JSON-serializable', { cause: error });
    }
    if (json === undefined) {
      throw new SqsMessageConversionError(`Payload of type ${typeof payload} has no JSON form`);
    }
    return json;
  }

  /**
   * @param body JSON text.
   * @param message The AWS SDK message, for the error message.
   * @returns The parsed value.
   * @throws SqsMessageConversionError If the body is not valid JSON.
   */
  deserialize(body: string, message: Message): unknown {
    try {
      return JSON.parse(body);
    } catch (error) {
      throw new SqsMessageConversionError(
        `Body of message ${message.MessageId} is not valid JSON`,
        {
          cause: error,
        },
      );
    }
  }
}
