# 03 — Error Handling Semantics, SLO Signals & Architecture Review Outline

This specification defines:
1. The **failure-mode flowchart** and exact **offset invariants** for every `SapError` branch.
2. **Operational alerting thresholds** tied to the task JMX MBeans and known design trade-offs.
3. A **5-slide architecture review outline** covering problem framing, runtime architecture, fault tolerance, observability, and the SAP production roadmap.

---

## Error-Handling & Offset Semantics Flowchart

```mermaid
flowchart TD
    Poll["SapSourceTask.poll()\nclient.fetchChanges(sapObject, currentCursor, batchSize)"]
    Match{"Result from\nSapClient?"}

    Poll --> Match

    %% Happy path
    Match -->|"Right(event)"| DataRec["RecordBuilder.buildDataRecord()\nEmit to sap.dev.{object-suffix}"]
    DataRec --> AdvData["Offset ADVANCES\ncursors[obj] = event.cursor\nRecordsPolledTotal + 1"]

    %% Transient error branch
    Match -->|"Left(TransientSapError)\n(e.g. RFC timeout, network blip)"| RetryInc["Increment consecutiveRetries[obj]\nUpdate JMX gauge = max across objects\nRetriableErrorsTotal + 1"]
    RetryInc --> CheckMax{"maxConsecutiveRetries > 0\nand retries > max?"}
    CheckMax -->|"No"| Backoff["Sleep exponential backoff\n(retry.backoff.ms -> retry.max.backoff.ms)\nThrow RetriableException"]
    Backoff --> HoldRetry["Offset UNCHANGED\nNext poll retries exact same cursor"]
    CheckMax -->|"Yes"| FatalRetry["FatalErrorsTotal + 1\nThrow ConnectException\nTask state -> FAILED"]
    FatalRetry --> HoldFatal["Offset UNCHANGED\nOperator fixes SAP & restarts task"]

    %% Poison record branch
    Match -->|"Left(PoisonRecordError)\n(e.g. malformed IDoc segment)"| Policy{"Configured\nerror.policy?"}

    Policy -->|"fail"| FailAct["FatalErrorsTotal + 1\nThrow ConnectException\nTask state -> FAILED"]
    FailAct --> HoldFail["Offset UNCHANGED\nBlocks partition until resolved"]

    Policy -->|"skip"| SkipAct["Log WARN with docId & errorCode\nSkippedRecordsTotal + 1\nDrop record"]
    SkipAct --> AdvSkip["Offset ADVANCES\ncursors[obj] = poison.cursor\nStream continues"]

    Policy -->|"dlq (default)"| DlqAct["RecordBuilder.buildDlqRecord()\nEmit SapDlqValue + error.* headers\nto sap.dev.dlq\nDlqRecordsTotal + 1"]
    DlqAct --> AdvDlq["Offset ADVANCES (once DLQ record is acked)\ncursors[obj] = poison.cursor\nStream continues + record preserved for replay"]

    %% Fatal error branch
    Match -->|"Left(FatalSapError)\n(e.g. auth failure, bad protocol)"| FatalAct["FatalErrorsTotal + 1\nThrow ConnectException\nTask state -> FAILED"]
    FatalAct --> HoldFatal2["Offset UNCHANGED\nOperator intervention required"]
```

### Offset Invariant Summary

| Error Class | Example | Task State | Offset Advances? | Design Rationale |
|---|---|---|---|---|
| `TransientSapError` | RFC timeout, SAP maintenance | `RUNNING` (retried) or `FAILED` (limit hit) | **No** | Temporary outages must never skip source events |
| `PoisonRecordError` (`fail`) | Corrupt IDoc / bad field | `FAILED` | **No** | Strict zero-loss mode when any bad record requires halting ingestion |
| `PoisonRecordError` (`skip`) | Corrupt IDoc / bad field | `RUNNING` | **Yes** | Explicit availability-over-completeness policy approved per deployment |
| `PoisonRecordError` (`dlq`) | Corrupt IDoc / bad field | `RUNNING` | **Yes** *(after DLQ broker ack)* | Keeps healthy orders flowing while retaining full payload for replay |
| `FatalSapError` | Bad credentials, corrupted offset | `FAILED` | **No** | Retrying cannot resolve invalid auth or corrupted state |

> **Kafka Connect API constraint:** Built-in `ErrantRecordReporter` exists only on **`SinkTaskContext`**, not `SourceTaskContext`. This plugin therefore implements explicit source-side `fail` / `skip` / `dlq` routing, attaching the poison record's cursor to the DLQ `SourceRecord` so the persisted offset advances only after Kafka acknowledges the DLQ write.

### Known Trade-Off (Backpressure in Multi-Object Tasks)
When a single task is assigned multiple SAP objects (`tasks.max < sap.objects.size`) and one object encounters `TransientSapError`, the current `sleepSafely(backoffMs)` inside `poll()` delays returning already-polled records from healthy sibling objects in that same cycle. The planned improvement replaces blocking sleep with a per-object `nextRetryAtMs` gate so healthy objects continue delivering without waiting on a degraded sibling.

---

## Operational Alerting & SLO Signals

ObjectName: `io.github.mbarekdevlab.connect.sap:type=SapSourceTask,connector="<name>",task="<task-id>"`

| Signal | Condition (Example Prod Alert) | Severity | First Operator Action |
|---|---|---|---|
| Task state (`_connect-status`) | `FAILED` for > 2 min | Critical | Inspect worker logs with MDC `[connector|task]`; resolve root cause before `POST /tasks/<id>/restart` |
| `ConsecutiveRetries` | `>= 50%` of `retry.max.consecutive` | Warning | Check SAP RFC/network availability before task escalates to `FAILED` |
| `DlqRecordsTotal` | Rate > 0 sustained > 5 min (or spike above baseline) | Warning | Consume `sap.<env>.dlq` inspecting `error.code` / `error.message` headers for schema or mapping drift |
| `now - LastCursorEpochMs` | Exceeds object freshness SLO (e.g., > 15 min) | Warning | Confirm whether SAP is idle or task is blocked on retries / broker backpressure |
| `(RecordsPolledTotal + DlqRecordsTotal) - RecordsCommittedTotal` | Monotonically growing gap | Critical | Investigate Kafka broker latency, disk/ISR health, or converter serialization bottlenecks (`commitRecord` fires for both valid and DLQ records) |
| `LastPollDurationMs` | Sustained > `poll.interval.ms * 5` | Warning | Reduce `batch.size`, check SAP delta query index (`CDHDR`/`VBAK`), or shard tasks |

---

## Architecture Review Outline (5 Slides)

### Slide 1 — Problem Statement & Integration Use Cases
- **Problem:** Classic SAP interfaces (RFC/BAPI, IDocs, batch extracts) were never built for continuous event streaming — leading to latency gaps, lost rows on timestamp ties, poison-record stalls, and painful customer escalations.
- **Solution:** A Scala 3 / Apache Kafka `4.4.0` (KRaft) `SourceConnector` providing transport-independent delta extraction across `SALES_ORDER` (`VBAK`), `BUSINESS_PARTNER` (`BUT000`), and `MATERIAL` (`MARA`).
- **Key decision:** Decouple SAP transport (`SapClient` port) from Connect lifecycle, offset durability, DLQ routing, and observability.

### Slide 2 — 7-Step Kafka Connect Runtime Architecture
- **Reference diagram:** [01-system-architecture.md](01-system-architecture.md)
  - Emphasize the runtime boundary: `SapSourceTask` returns `SourceRecord`s; **`WorkerSourceTask`** owns serialization (`JsonConverter`), Kafka production, acks, and `_connect-offsets` flushes.
  - Round-robin task partitioning capped at `sap.objects.size` (zero idle tasks); multi-SID/client isolation via `(sap_client, sap_object, sap_system_id)`.
- **Key decision:** Directory-based plugin staging (`stageConnectPlugin`, `connect-api % Provided`, JVM 17 bytecode) avoids shaded uber-JAR `ServiceLoader` conflicts and mounts proprietary `sapjco3.jar` externally.

### Slide 3 — Fault Tolerance, Watermarks & Verified Defect Resolution
- **Error taxonomy (flowchart above):** `TransientSapError` (backoff, hold offset), `PoisonRecordError` (`fail` / `skip` / `dlq` with DLQ ack before offset commit), `FatalSapError` (fail fast).
- **Real production defect caught & fixed:** OpenJDK `Map.of()` randomizes iteration order per JVM restart (`SALT32L`), silently losing `_connect-offsets` keys. Fixed via sorted unmodifiable `LinkedHashMap` and verified live across worker restarts (`Resuming ... from committed offset SapCursor(..., *-00000011)`).
- **Quality proof:** 26 automated ScalaTest + ScalaCheck specs (property-based cursor ordering & partitioning invariants, retry escalation, DLQ/skip/fail policies, MBean cleanup on failed `start()`).

### Slide 4 — Observability, SLOs & Delivery Guarantees
- **Telemetry:** MDC-scoped SLF4J logs + lock-free per-task JMX MBeans mapped to concrete alerting thresholds (table above). `ConsecutiveRetries` aggregates as `max` across assigned objects so healthy streams never mask failing siblings.
- **Operations:** Customer-ready runbook covering REST lifecycle, offset reset, BusyBox `wget` healthchecks for minimal Kafka `4.4.0` images, and the [2026-12-27 Postmortem](../postmortems/2026-12-27-connect-offset-restart-and-mock-backpressure.md).
- **Key decision:** Explicitly declare KIP-618 `exactlyOnceSupport() = UNSUPPORTED` (at-least-once + deterministic composite keys for idempotent downstream upserts) rather than over-claiming EOS without transactional SAP snapshots.

### Slide 5 — Production SAP Extension Roadmap
1. **SAP Transport Adapters:** Implement **SAP JCo / RFC** (`CDHDR`/`CDPOS` / custom `Z_DELTA_EXTRACT`), **IDocs**, and **S/4HANA OData delta tokens** behind `SapClient`.
2. **Horizontal Table Sharding:** Sub-partition high-volume tables (`VBAK`) by `MANDT`, `BUKRS`, or document-number range + non-blocking per-object `nextRetryAtMs` backoff.
3. **CI & Regression Testing:** Testcontainers suite against real Kafka + Connect workers in Jenkins / GitHub Actions with static analysis (SonarQube).
4. **Observability & Schemas:** Prometheus JMX Exporter + Grafana, Kafka 4.x native `PluginMetrics` (**KIP-877**), and Schema Registry (Avro/Protobuf).
5. **Security, HA & Streams:** 3-broker KRaft cluster (`RF=3`, `min.insync.replicas=2`), TLS/SASL, Vault `ConfigProvider` secrets, and Kafka Streams Java-DSL validation/enrichment (**KIP-1244**).

---

## Related Documents
- [01 — System Architecture & 7-Step Lifecycle](01-system-architecture.md)
- [02 — Code Walkthrough & Runtime Interactions](02-code-walkthrough-from-scratch.md)
- [Postmortem (2026-12-27): Offset Restart Stability & Runtime Hardening](../postmortems/2026-12-27-connect-offset-restart-and-mock-backpressure.md)
