import type { Message } from '@aws-sdk/client-sqs';
import type { MessageConverter } from './converter.js';
import type { ErrorReporter } from './error-reporter.js';
import { type SqsMessage, toSqsMessage } from './message.js';

/** `ok`: delete the message. Otherwise keep it, so SQS retries it; `error` is what failed. */
export type DispatchResult =
  | { readonly ok: true; readonly message: SqsMessage }
  | { readonly ok: false; readonly kind: 'conversion' | 'handler'; readonly error: unknown };

export interface DispatcherOptions {
  readonly queue: string;
  readonly converter: MessageConverter;
  /** Calls the listener. */
  readonly invoke: (message: SqsMessage) => unknown;
  readonly errorReporter: ErrorReporter;
}

/** Converts a received message, calls the listener and reports failures. */
export class Dispatcher {
  constructor(private readonly options: DispatcherOptions) {}

  /** Resolves after the error handlers of a failure have finished. Never rejects. */
  async dispatch(raw: Message): Promise<DispatchResult> {
    const { queue, converter, invoke, errorReporter } = this.options;
    let message: SqsMessage;
    try {
      message = toSqsMessage(queue, raw, converter.deserialize(raw.Body ?? '', raw));
    } catch (error) {
      const unconverted = toSqsMessage(queue, raw, undefined);
      await errorReporter.report(error, { queue, kind: 'conversion', message: unconverted });
      return { ok: false, kind: 'conversion', error };
    }
    try {
      await invoke(message);
      return { ok: true, message };
    } catch (error) {
      await errorReporter.report(error, { queue, kind: 'handler', message });
      return { ok: false, kind: 'handler', error };
    }
  }
}
