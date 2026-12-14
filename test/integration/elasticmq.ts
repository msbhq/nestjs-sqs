import { randomUUID } from 'node:crypto';
import { CreateQueueCommand, DeleteQueueCommand, SQSClient } from '@aws-sdk/client-sqs';

// ElasticMQ accepts any credentials.
export const client = new SQSClient({
  endpoint: process.env.SQS_ENDPOINT ?? 'http://localhost:9324',
  region: 'eu-west-1',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

/** Creates a queue with a unique name; FIFO queues get the `.fifo` suffix. */
export async function createQueue(
  prefix: string,
  fifo = false,
  attributes: Record<string, string> = {},
): Promise<string> {
  const { QueueUrl } = await client.send(
    new CreateQueueCommand({
      QueueName: `${prefix}-${randomUUID()}${fifo ? '.fifo' : ''}`,
      Attributes: { ...attributes, ...(fifo ? { FifoQueue: 'true' } : {}) },
    }),
  );
  if (!QueueUrl) {
    throw new Error('CreateQueue returned no URL');
  }
  return QueueUrl;
}

export async function deleteQueue(url: string): Promise<void> {
  await client.send(new DeleteQueueCommand({ QueueUrl: url }));
}
