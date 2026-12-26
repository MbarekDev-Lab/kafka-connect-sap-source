# ADR-0002: Source-Side Error Handling and Dead-Letter Routing

## Status
Accepted

## Context
In Apache Kafka Connect, `ErrantRecordReporter` and the built-in `errors.deadletterqueue.*` worker properties apply to **sink connectors** (`SinkTaskContext`). Source connectors cannot delegate poison-record routing to the Connect framework.

In business-critical SAP pipelines, a single malformed IDoc segment must neither silently disappear nor permanently block unrelated orders.

## Decision
Classify all adapter failures into a sealed `SapError` ADT:
1. `TransientSapError`: Temporary connectivity/RFC errors. Throw `RetriableException` with capped exponential backoff (`retry.backoff.ms` → `retry.max.backoff.ms`), leave the cursor unchanged, and escalate to fatal `ConnectException` once `retry.max.consecutive` is exceeded.
2. `PoisonRecordError`: Record-level data/parsing failure. Governed by explicit `error.policy`:
   - `fail`: Halt task immediately (`ConnectException`) without advancing offset.
   - `skip`: Log diagnostic context, increment `SkippedRecordsTotal`, and advance cursor.
   - `dlq` (default): Emit a schema'd dead-letter `SourceRecord` (containing `raw_payload`, `error_code`, `error_message`, and Connect headers) to `dlq.topic`, increment `DlqRecordsTotal`, and advance cursor so subsequent records continue flowing.
3. `FatalSapError`: Unrecoverable auth/protocol/configuration failure. Transition task to `FAILED`.

Cross-field validation enforces that `dlq.topic` is present and valid whenever `error.policy=dlq`.

## Consequences
- Operators gain explicit, predictable control over data-quality vs availability trade-offs per customer deployment.
- Every DLQ event remains replayable after fixing the root cause or mapping bug.
- Because the DLQ record carries the poison record's cursor as its Connect source offset, Connect only advances the persisted offset once the DLQ record itself is acknowledged by Kafka.
