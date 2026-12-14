export type { MessageConverter } from './core/converter.js';
export { JsonMessageConverter } from './core/converter.js';
export {
  SqsConfigurationError,
  SqsMessageConversionError,
  SqsSendBatchError,
} from './core/errors.js';
export type { SqsErrorContext, SqsListenerOptions } from './core/listener.js';
export type { SqsMessage } from './core/message.js';
export type { SqsQueueOptions } from './core/queue-registry.js';
export type { SendBatchFailure, SendOptions, SendResult } from './core/send.js';
export { OnSqsError, SqsListener } from './nest/decorators.js';
export { SqsModule } from './nest/sqs.module.js';
export type { SqsModuleAsyncOptions, SqsModuleOptions } from './nest/sqs-module-options.js';
export { SqsTemplate } from './nest/sqs-template.js';
