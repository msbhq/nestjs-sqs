# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-14

### Added

- `SqsModule.forRoot` / `forRootAsync` with a single `queues` map.
- `@SqsListener`, `@OnSqsError`, `SqsMessage`, `SqsErrorContext`.
- Listeners start in `onApplicationBootstrap` and drain in `onModuleDestroy`, within `shutdownTimeoutMs`
  (default 20 s). Startup fails unless it is an integer from 0 to 2147483647.
- Each message is deleted as soon as its listener succeeds.
- FIFO queues: the message groups of a poll run in parallel, the messages of a group one at a time, in
  order. After a failure, the later messages of the group in the poll are not processed. On shutdown,
  the messages of a group not started yet are made visible again at once.
- Receives ask for system attributes with `AttributeNames` too, for older `@aws-sdk/client-sqs` 3.x.
- Startup fails with `SqsConfigurationError` on an unknown queue, two listeners on one queue, a listener
  or error handler on a request-scoped or transient provider, an enabled queue without URL, or invalid
  listener options (also on a disabled queue). Listeners on disabled queues are skipped.
- Error handlers run queue handlers first, then the handlers of all queues.
- `SqsTemplate.send` / `sendBatch`. A throttled entry has `senderFault: false`.
- `MessageConverter` and the default `JsonMessageConverter`.
- `SqsConfigurationError`, `SqsMessageConversionError`, `SqsSendBatchError`.
- `@msbhq/nestjs-sqs/testing`: `SqsTestingModule` and `SqsTestHarness`, with types for
  `moduleResolution` `node10` too (`typesVersions`).
- `SqsTestHarness.deliver` runs a message through the queue's converter, its listener and its error
  handlers, as a receive does, and rejects with the failure after the handlers ran.
- `SqsTestingModule` runs the listener startup checks at bootstrap: unknown queue (when `queues` is
  set), two listeners on one queue, a listener or error handler on a request-scoped or transient provider.
- Node.js 22.12 or later.
