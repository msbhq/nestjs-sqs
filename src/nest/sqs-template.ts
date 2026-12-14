import { Inject, Injectable } from '@nestjs/common';
import { type ResolvedQueue, resolveQueue } from '../core/queue-registry.js';
import type { SendOptions, SendResult } from '../core/send.js';
import { sendMessage, sendMessageBatch } from '../core/sender.js';
import type { SqsModuleOptions } from './sqs-module-options.js';
import { SQS_MODULE_OPTIONS } from './tokens.js';

/** Sends messages to the queues of `SqsModuleOptions.queues`. */
@Injectable()
export class SqsTemplate {
  constructor(@Inject(SQS_MODULE_OPTIONS) private readonly options: SqsModuleOptions) {}

  /**
   * Serializes the payload with the queue's converter and sends it.
   *
   * @param queue Logical queue name.
   * @param payload Message payload.
   * @param options Delay, FIFO and attribute options.
   * @returns The message ID and, on FIFO queues, the sequence number.
   * @throws SqsConfigurationError If the queue is unknown, disabled or has no URL.
   * @throws SqsMessageConversionError If the payload cannot be serialized.
   */
  async send<T>(queue: string, payload: T, options: SendOptions = {}): Promise<SendResult> {
    return sendMessage(this.resolve(queue), payload, options);
  }

  /**
   * Serializes every entry, then sends them in order, in requests of at most 10 entries
   * within the SQS batch size limit. An entry over the SQS message size limit is not sent
   * and fails with code `MessageTooLong`. A failed request does not stop the next ones, except
   * on a FIFO queue: once an entry of a group fails, the later entries of that group fail with
   * code `NotSent`, so a retry keeps their order. Other groups are still sent.
   *
   * @param queue Logical queue name.
   * @param entries Payloads with their send options.
   * @returns One result per entry, in input order.
   * @throws SqsConfigurationError If the queue is unknown, disabled or has no URL.
   * @throws SqsMessageConversionError If a payload cannot be serialized; nothing is sent.
   * @throws SqsSendBatchError If at least one entry was not sent; it lists the sent and failed entries.
   */
  async sendBatch<T>(
    queue: string,
    entries: ReadonlyArray<{ payload: T } & SendOptions>,
  ): Promise<SendResult[]> {
    return sendMessageBatch(this.resolve(queue), entries);
  }

  private resolve(queue: string): ResolvedQueue {
    return resolveQueue(this.options.queues, queue, this.options.client);
  }
}
