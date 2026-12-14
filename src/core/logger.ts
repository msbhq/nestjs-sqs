/**
 * Where the core logs what it cannot report elsewhere. The Nest layer adapts `Logger`.
 * Must not throw: the poller logs from its last-resort catch.
 */
export interface SqsLogger {
  error(message: string, error?: unknown): void;
  warn(message: string): void;
}
