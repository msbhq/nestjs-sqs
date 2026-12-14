import { Logger } from '@nestjs/common';
import type { SqsLogger } from '../core/logger.js';

/** `SqsLogger` over the Nest `Logger`; an app logger that throws is ignored. */
export class NestSqsLogger implements SqsLogger {
  private readonly logger = new Logger('SqsModule');

  error(message: string, error?: unknown): void {
    try {
      if (error === undefined) {
        this.logger.error(message);
      } else {
        this.logger.error(message, error instanceof Error ? (error.stack ?? error.message) : error);
      }
    } catch {
      // The poller logs from its last-resort catch: a throw here would stop it.
    }
  }

  warn(message: string): void {
    try {
      this.logger.warn(message);
    } catch {
      // Same as error().
    }
  }
}
