import type { SendBatchFailure, SendResult } from './send.js';

/** Invalid module, queue or listener configuration. Thrown at startup or when a queue is resolved. */
export class SqsConfigurationError extends Error {
  override readonly name = 'SqsConfigurationError';
}

/** A payload could not be serialized, or a message body could not be deserialized. */
export class SqsMessageConversionError extends Error {
  override readonly name = 'SqsMessageConversionError';
}

/** At least one entry of `SqsTemplate.sendBatch` was not sent. */
export class SqsSendBatchError extends Error {
  override readonly name = 'SqsSendBatchError';

  /**
   * @param message Error message.
   * @param successful Entries that were sent, with their index in the input.
   * @param failed Entries that were not sent, with their index in the input.
   */
  constructor(
    message: string,
    readonly successful: ReadonlyArray<SendResult & { readonly index: number }>,
    readonly failed: ReadonlyArray<SendBatchFailure>,
  ) {
    super(message);
  }
}
