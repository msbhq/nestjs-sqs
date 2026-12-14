import type { SqsErrorContext, SqsErrorHandlerMethod } from './listener.js';
import type { SqsLogger } from './logger.js';

/** Passes errors of one queue to its error handlers, or to the logger when there is none. Never throws. */
export class ErrorReporter {
  constructor(
    private readonly handlers: ReadonlyArray<SqsErrorHandlerMethod>,
    private readonly logger: SqsLogger,
  ) {}

  /** Runs the handlers one after the other, in registration order. */
  async report(error: unknown, context: SqsErrorContext): Promise<void> {
    if (this.handlers.length === 0) {
      this.logger.error(`SQS ${context.kind} error on queue "${context.queue}"`, error);
      return;
    }
    for (const handler of this.handlers) {
      try {
        await handler(error, context);
      } catch (handlerError) {
        this.logger.error(
          `SQS error handler failed on ${context.kind} error of queue "${context.queue}"`,
          handlerError,
        );
      }
    }
  }
}
