# Architecture: Kafka Connect SAP Source Plugin

This repository combines foundational Apache Kafka 4.4.0 (KRaft) clients in Scala 3 with a **production-patterned Kafka Connect `SourceConnector` plugin** for streaming SAP change documents into Kafka.

## High-Level Data Flow

```mermaid
flowchart LR
    subgraph SAP["SAP Source Layer (Port / Adapter)"]
        direction TB
        Mock["MockSapClient\n(dev / tests)"]
        JCo["Future: JCo / RFC Adapter\n(CDHDR, BAPI, Z_DELTA_EXTRACT)"]
        OData["Future: OData / IDoc Adapter\n(S/4HANA delta tokens)"]
    end

    subgraph Connect["Kafka Connect Distributed Worker (8083)"]
        direction TB
        Conn["SapSourceConnector\nvalidate() / taskConfigs()"]
        T0["SapSourceTask #0\nSALES_ORDER (VBAK)"]
        T1["SapSourceTask #1\nBUSINESS_PARTNER (BUT000)"]
        T2["SapSourceTask #2\nMATERIAL (MARA)"]
        JMX["JMX MBeans\n(per connector & task)"]
    end

    subgraph Kafka["Apache Kafka 4.4.0 (KRaft)"]
        direction TB
        Offsets["_connect-offsets\n(composite watermark)"]
        SO["sap.dev.sales-orders"]
        BP["sap.dev.business-partners"]
        MAT["sap.dev.materials"]
        DLQ["sap.dev.dlq\n(headers + raw payload)"]
    end

    SAP --> T0 & T1 & T2
    Conn -. assigns .-> T0 & T1 & T2
    T0 & T1 & T2 --> JMX
    T0 --> SO
    T1 --> BP
    T2 --> MAT
    T0 & T1 & T2 -->|error.policy=dlq| DLQ
    T0 & T1 & T2 <-->|read / commit| Offsets
```

## Module Responsibilities

| Package | Responsibility |
|---|---|
| `io.github.mbarekdevlab.connect.sap` | `SapSourceConnector` (config validation, task partitioning, KIP-618 declaration) and `SapSourceTask` (poll loop, offset restore, retry/backoff, MDC logging) |
| `...config` | `SapSourceConfig` (`ConfigDef` groups, validators, `Password` masking, cross-field checks) and `ErrorPolicy` (`fail` / `skip` / `dlq`) |
| `...domain` | `SapObject` (logical object ↔ SAP table / IDoc type), `SapCursor` (composite watermark), `SapChangeEvent` (Connect `Schema` / `Struct`), `SapError` ADT |
| `...client` | `SapClient` port trait, `MockSapClient` (deterministic seed + same-timestamp ties + fault injection), `SapClientFactory` |
| `...mapping` | `RecordBuilder` producing domain and DLQ `SourceRecord`s with tracing headers |
| `...metrics` | `SapConnectorMetricsMBean` / `SapConnectorMetrics` exposing thread-safe counters and gauges via platform JMX |

## Extending to Real SAP Transports

Adding a live SAP transport requires implementing only `SapClient` and registering a branch in `SapClientFactory`:

1. **SAP JCo / RFC** (`sap.client.mode=jco`): Pool connections via `JCoDestinationManager`, call delta-enabled RFC/BAPI modules (e.g., `CDHDR`/`CDPOS` or custom `Z_DELTA_EXTRACT`), map `JCoException` groups (`ABAP_EXCEPTION`, `JCO_ERROR_COMMUNICATION`) to `TransientSapError` vs `FatalSapError`.
2. **SAP IDoc** (`sap.client.mode=idoc`): Drain staging queues or `IDocDocumentList` handlers with `DOCNUM` as the monotonic tie-breaker inside `SapCursor`.
3. **SAP OData** (`sap.client.mode=odata`): Map S/4HANA delta tokens or `LastChangeDateTime` + key fields into the `SapCursor` offset map.

## Failure-Mode Matrix

| Condition | Classified Error | Task Behavior | Offset Behavior |
|---|---|---|---|
| Network blip, RFC timeout, SAP maintenance | `TransientSapError` | Exponential backoff, throws `RetriableException` (escalates to `ConnectException` after `retry.max.consecutive`) | **Unchanged** (replays exact watermark) |
| Corrupt IDoc segment / invalid field | `PoisonRecordError` | `fail`: throws `ConnectException`; `skip`: logs & drops; `dlq`: emits structured envelope + headers to `dlq.topic` | `fail`: unchanged; `skip`/`dlq`: **advances** |
| Invalid credentials, missing config, corrupted offset | `FatalSapError` / `ConnectException` | Task transitions to `FAILED` immediately for operator intervention | **Unchanged** |

## Related ADRs
- [ADR-0001: Composite Watermark Offset Strategy](adr/0001-composite-watermark-offset-strategy.md)
- [ADR-0002: Source-Side Error Handling and DLQ](adr/0002-source-error-handling-and-dlq.md)
- [ADR-0003: Kafka Connect Plugin Isolation](adr/0003-kafka-connect-plugin-isolation.md)
