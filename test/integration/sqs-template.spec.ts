import { type Message, ReceiveMessageCommand } from '@aws-sdk/client-sqs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { toSqsMessage } from '../../src/core/message.js';
import { SqsTemplate } from '../../src/index.js';
import { client, createQueue, deleteQueue } from './elasticmq.js';

async function receive(url: string, count: number): Promise<Message[]> {
  const messages: Message[] = [];
  for (let attempt = 0; attempt < 10 && messages.length < count; attempt++) {
    const { Messages = [] } = await client.send(
      new ReceiveMessageCommand({
        QueueUrl: url,
        MaxNumberOfMessages: 10,
        WaitTimeSeconds: 1,
        MessageSystemAttributeNames: ['All'],
        MessageAttributeNames: ['All'],
      }),
    );
    messages.push(...Messages);
  }
  return messages;
}

describe('SqsTemplate on ElasticMQ', () => {
  let standardUrl: string;
  let fifoUrl: string;
  let template: SqsTemplate;

  beforeAll(async () => {
    [standardUrl, fifoUrl] = await Promise.all([
      createQueue('template'),
      createQueue('template', true),
    ]);
    template = new SqsTemplate({
      client,
      queues: { standard: { url: standardUrl }, fifo: { url: fifoUrl } },
    });
  });
  afterAll(() => Promise.all([deleteQueue(standardUrl), deleteQueue(fifoUrl)]));

  it('sends a message with attributes to a standard queue', async () => {
    const attributes = { kind: { DataType: 'String', StringValue: 'sms' } };

    const { messageId, sequenceNumber } = await template.send(
      'standard',
      { id: 1 },
      { messageAttributes: attributes },
    );

    const [raw, ...others] = await receive(standardUrl, 1);
    expect(others).toEqual([]);
    expect(sequenceNumber).toBeUndefined();
    expect(raw?.Attributes).toMatchObject({ SentTimestamp: expect.any(String) });
    expect(toSqsMessage('standard', raw as Message, { id: 1 })).toMatchObject({
      id: messageId,
      rawBody: '{"id":1}',
      receiveCount: 1,
      sentAt: expect.any(Date),
      messageAttributes: attributes,
    });
  });

  it('sends to a FIFO queue with group and deduplication IDs', async () => {
    const first = await template.send(
      'fifo',
      { id: 1 },
      { groupId: 'g-1', deduplicationId: 'd-1' },
    );
    const duplicate = await template.send(
      'fifo',
      { id: 1 },
      { groupId: 'g-1', deduplicationId: 'd-1' },
    );

    expect(first.sequenceNumber).toEqual(expect.any(String));
    expect(duplicate.messageId).toBe(first.messageId);
    const messages = await receive(fifoUrl, 1);
    expect(messages.map((raw) => toSqsMessage('fifo', raw, undefined))).toEqual([
      expect.objectContaining({
        id: first.messageId,
        groupId: 'g-1',
        deduplicationId: 'd-1',
        receiveCount: 1,
      }),
    ]);
  });

  it('sends a batch of 25 entries in input order', async () => {
    const entries = Array.from({ length: 25 }, (_, id) => ({ payload: { id } }));

    const results = await template.sendBatch('standard', entries);

    expect(results).toHaveLength(25);
    const received = await receive(standardUrl, 25);
    const bodyById = new Map(received.map(({ MessageId, Body }) => [MessageId, Body]));
    expect(results.map(({ messageId }) => bodyById.get(messageId))).toEqual(
      entries.map(({ payload }) => JSON.stringify(payload)),
    );
  });
});
