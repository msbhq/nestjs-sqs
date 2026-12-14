import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { client, createQueue, deleteQueue } from './elasticmq.js';

describe('ElasticMQ', () => {
  let queueUrl: string;

  beforeAll(async () => {
    queueUrl = await createQueue('infra');
  });
  afterAll(() => deleteQueue(queueUrl));

  it('sends, receives and deletes a message', async () => {
    const { MessageId } = await client.send(
      new SendMessageCommand({ QueueUrl: queueUrl, MessageBody: '{"id":1}' }),
    );

    const { Messages } = await client.send(
      new ReceiveMessageCommand({ QueueUrl: queueUrl, WaitTimeSeconds: 5 }),
    );

    expect(Messages).toEqual([expect.objectContaining({ MessageId, Body: '{"id":1}' })]);
    await client.send(
      new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: Messages?.[0]?.ReceiptHandle }),
    );
    const { Messages: left } = await client.send(
      new ReceiveMessageCommand({ QueueUrl: queueUrl, WaitTimeSeconds: 1 }),
    );
    expect(left ?? []).toEqual([]);
  });
});
