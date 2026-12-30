# 02 — Code Walkthrough & Runtime Interactions

This document specifies how the Scala 3 components interact **at startup**, **during a normal `poll()` cycle**, **under transient failure/retry**, and **on poison-record DLQ routing**, defines package boundaries and concurrency contracts, and explains the correctness invariants of **`SapCursor`**.

---

## Sequence Diagram: Startup, Poll, Retry, and DLQ Ack Ordering

```mermaid
sequenceDiagram
    autonumber
    participant W as WorkerSourceTask (Connect Runtime)
    participant C as SapSourceConnector
    participant Cfg as SapSourceConfig
    participant T as SapSourceTask
    participant O as OffsetStorageReader (_connect-offsets)
    participant S as SapClient (MockSapClient)
    participant R as RecordBuilder
    participant M as SapConnectorMetrics (JMX)
    participant K as Kafka Broker

    Note over W,K: Phase A — Startup & Work Partitioning
    W->>C: start(props)
    C->>Cfg: parse ConfigDef + validateCrossField(props)
    Cfg-->>C: validated SapSourceConfig
    W->>C: taskConfigs(maxTasks = 3)
    C-->>W: 3 task configs (SALES_ORDER, BUSINESS_PARTNER, MATERIAL)

    W->>T: initialize(context) & start(taskProps)
    T->>M: register() JMX MBean
    T->>S: SapClientFactory.create(config)
    T->>O: offset(sourcePartition)
    O-->>T: committed offset map (or null on cold start)
    Note right of T: SapCursor.fromOffsetMap() validates\nor fails fast (closing client + unregistering MBean)

    Note over W,K: Phase B — Normal Poll Cycle
    W->>T: poll()
    T->>S: fetchChanges(sapObject, currentCursor, batchSize)
    S-->>T: Right(FetchBatch(valid events))
    T->>R: buildDataRecord(event, targetTopic, now, connectorName)
    R-->>T: SourceRecord (Schema + Struct + headers + cursor offset)
    T->>T: advance in-memory cursor
    T->>M: recordPolled(1) & recordCursorEpochMs(ts)
    T-->>W: SourceRecord batch
    W->>K: produce records (JsonConverter + broker ack)
    K-->>W: RecordMetadata
    W->>T: commitRecord(record, metadata)
    T->>M: recordCommitted()
    W->>K: flush cursor to _connect-offsets (every 5s)

    Note over W,K: Phase C — Transient Failure & Backoff Retry
    W->>T: poll()
    T->>S: fetchChanges(sapObject, currentCursor, batchSize)
    S-->>T: Left(TransientSapError("RFC timeout"))
    T->>M: recordRetriableError(max across objects)
    Note right of T: Cursor HELD unchanged\nSleeps exponential backoff (500ms -> 30s cap)
    T-->>W: throws RetriableException (or ConnectException if limit exceeded)

    Note over W,K: Phase D — Poison Record with error.policy = dlq
    W->>T: poll()
    T->>S: fetchChanges(sapObject, currentCursor, batchSize)
    S-->>T: Left(PoisonRecordError(cursor, rawPayload))
    T->>R: buildDlqRecord(error, ..., dlqTopic, connectorName)
    R-->>T: DLQ SourceRecord carrying poison record's cursor
    T->>M: recordDlq()
    T-->>W: SourceRecord batch
    W->>K: produce DLQ envelope to sap.dev.dlq
    K-->>W: broker ack
    W->>T: commitRecord(dlqRecord, metadata)
    T->>M: recordCommitted()
    W->>K: flush poison cursor to _connect-offsets (ONLY after DLQ ack)
```

> **Startup cleanup invariant:** Kafka Connect does **not** invoke `stop()` when `start()` throws. `SapSourceTask.start()` wraps `clientFactory()` and `restoreOffsets()` in `try / catch NonFatal`, closing `client` and unregistering the JMX MBean before rethrowing.

---

## Threading & Lifecycle Contract

Understanding Connect's execution model avoids subtle concurrency bugs:

| State / Resource | Thread Access | Synchronization Mechanism |
|---|---|---|
| `stopping` | Written by `stop()` thread, read by `poll()` thread | `@volatile` flag for immediate visibility without lock contention |
| `cursors`, `consecutiveRetries` | Accessed only by the single task poll thread | `mutable.Map` (Connect guarantees single-threaded `poll()` per `SourceTask` instance) |
| `SapConnectorMetrics` | Updated by `poll()` and `commitRecord()`, read concurrently by JMX scraper threads | `AtomicLong` / `AtomicInteger` (lock-free, safe for Prometheus JMX Exporter) |
| SLF4J `MDC` (`connector`, `task`) | Shared worker thread pool | `withMdc` saves and restores previous thread-local values in `finally` to prevent cross-task log pollution |
| `SapSourceConnector.parsedConfig` | Lifecycle methods called by herder thread | `@volatile` reference cleared in `stop()` |

---

## Package Responsibilities & Boundaries

| Package | Boundary | Classes & Responsibilities |
|---|---|---|
| `io.github.mbarekdevlab.connect.sap` | **Connect Lifecycle** | `SapSourceConnector` validates configuration (`validate()`), assigns SAP objects across tasks (`taskConfigs()`), and declares KIP-618 `exactlyOnceSupport() = UNSUPPORTED`. `SapSourceTask` executes the `poll()` loop, restores offsets from `OffsetStorageReader`, classifies errors, manages backoff, and populates SLF4J MDC. |
| `...config` | **Configuration & Policy** | `SapSourceConfig` defines grouped `ConfigDef` entries, masks `sap.password`, trims string values to match validation 1:1, and enforces cross-field invariants (e.g., `dlq.topic` required when `error.policy=dlq`). `ErrorPolicy` models the poison-record strategy: `Fail`, `Skip`, `Dlq`. |
| `...domain` | **Domain Model & Contracts** | `SapObject` maps logical names (`SALES_ORDER`) to SAP tables (`VBAK`), IDoc types (`ORDERS05`), and topic suffixes (`sales-orders`). `SapCursor` encodes the composite watermark. `SapChangeEvent` holds versioned Connect `Schema`s (`SapChangeKey` v1, `SapChangeValue` v1, `SapDlqValue` v1). `SapError` defines the sealed error hierarchy. |
| `...client` | **SAP Transport Port / Adapter** | `SapClient` defines the transport contract (`fetchChanges` + `close`). `MockSapClient` implements deterministic simulation with rate-limiting (`liveEventIntervalMs`), bounded retention (`maxRetainedRecordsPerObject`), monotonic resume (`syncSequenceWithCursor`), same-timestamp ties, and fault injection. `SapClientFactory` dispatches on `sap.client.mode`. |
| `...mapping` | **Record Serialization Contract** | `RecordBuilder` translates domain events and poison errors into Kafka Connect `SourceRecord`s with typed `Schema`/`Struct`, deterministic partition/offset maps, and tracing headers (`sap.source`, `connector.name`, `sap.table`, `sap.idoc.type`, `error.code`, etc.). |
| `...metrics` | **Observability** | `SapConnectorMetricsMBean` and `SapConnectorMetrics` expose lock-free counters and gauges via platform JMX (`io.github.mbarekdevlab.connect.sap:type=SapSourceTask,...`). |

---

## Composite Watermark Cursor (`SapCursor`) Invariants

### 1. Strict Total Order Across Same-Timestamp Ties
SAP batch jobs frequently post **multiple documents within the exact same millisecond**. Suppose the last committed watermark is only a timestamp: `1735689600000`.

| Strategy | Query | Failure Mode |
|---|---|---|
| Strict greater-than | `WHERE updated_at > 1735689600000` | **Silent data loss** — if `VBAK-00000001` and `VBAK-00000002` share timestamp `1735689600000` and a batch splits between them, `VBAK-00000002` is skipped forever. |
| Greater-than-or-equal | `WHERE updated_at >= 1735689600000` | **Infinite loop / duplicates** — if a full batch shares one timestamp, subsequent polls re-read the exact same rows indefinitely. |

`SapCursor` establishes a **strict total order** on `(updated_at_epoch_ms, doc_id)`:
1. Compare `updated_at_epoch_ms` ascending.
2. On equal timestamps, compare `doc_id` lexicographically (`VBAK-00000001` < `VBAK-00000002`).

| Record | `updated_at_epoch_ms` | `doc_id` | Strictly After `(1735689600000, "VBAK-00000001")`? |
|---|---|---|---|
| #1 | `1735689600000` | `VBAK-00000001` | **No** (already committed) |
| #2 | `1735689600000` | `VBAK-00000002` | **Yes** (same timestamp, higher `doc_id`) |
| #3 | `1735689601000` | `VBAK-00000003` | **Yes** (newer timestamp) |

This invariant is verified with **ScalaCheck property-based tests** (`SapCursorSpec`) plus cross-task resume tests (`SapSourceTaskSpec`).

### 2. Deterministic Offset Key Serialization (`LinkedHashMap` vs. `Map.of`)
Java's `Map.of(...)` randomizes iteration order **per JVM restart** (`ImmutableCollections.SALT32L`). Because Kafka Connect's `JsonConverter` serializes `_connect-offsets` keys in map iteration order without sorting entries, `Map.of(...)` caused silent offset loss and full reloads across worker restarts (see [Postmortem](../postmortems/2026-12-27-connect-offset-restart-and-mock-backpressure.md)).

`SapCursor` therefore always returns an unmodifiable `LinkedHashMap` in sorted insertion order:
- Partition key: `["sap_client", "sap_object", "sap_system_id"]`
- Offset value: `["doc_id", "updated_at_epoch_ms"]`

### 3. Schema Evolution Contract
All emitted schemas (`SapChangeKey`, `SapChangeValue`, `SapDlqValue`) declare explicit version `1`. Production evolution using Schema Registry should add only **optional fields with defaults** to keep downstream BI/DWH consumers backward-compatible.

---

## Related Documents
- [01 — System Architecture & 7-Step Lifecycle](01-system-architecture.md)
- [03 — Error Handling Semantics & Architecture Review Outline](03-error-handling-and-presentation.md)
- [Postmortem (2026-12-27): Offset Restart Stability & Runtime Hardening](../postmortems/2026-12-27-connect-offset-restart-and-mock-backpressure.md)
