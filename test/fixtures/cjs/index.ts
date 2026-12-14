import { strict as assert } from 'node:assert';
import {
  JsonMessageConverter,
  SqsListener,
  type SqsMessage,
  SqsModule,
  SqsTemplate,
} from '@msbhq/nestjs-sqs';
import { SqsTestHarness, SqsTestingModule } from '@msbhq/nestjs-sqs/testing';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';

class Handler {
  readonly received: Array<{ id: number }> = [];

  @SqsListener('orders')
  async handle(message: SqsMessage<{ id: number }>): Promise<void> {
    this.received.push(message.body);
  }
}

@Module({ imports: [SqsTestingModule.forRoot()], providers: [Handler] })
class AppModule {}

async function main(): Promise<void> {
  assert.match(require.resolve('@msbhq/nestjs-sqs'), /dist[\\/]cjs[\\/]index\.js$/);
  assert.match(
    require.resolve('@msbhq/nestjs-sqs/testing'),
    /dist[\\/]cjs[\\/]testing[\\/]index\.js$/,
  );
  assert.equal(new JsonMessageConverter().serialize({ id: 1 }), '{"id":1}');
  assert.equal(typeof SqsModule.forRoot, 'function');

  const app = await NestFactory.createApplicationContext(AppModule, { logger: false });
  await app.get(SqsTemplate).send('orders', { id: 1 });
  assert.deepEqual(app.get(SqsTestHarness).sent('orders'), [
    { payload: { id: 1 }, body: '{"id":1}', options: {} },
  ]);
  await app.get(SqsTestHarness).deliver('orders', { id: 2 });
  assert.deepEqual(app.get(Handler).received, [{ id: 2 }]);
  await app.close();
  console.log('cjs fixture ok');
}

main().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
