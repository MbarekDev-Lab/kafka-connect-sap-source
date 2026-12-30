# 01 — System Architecture & 7-Step Kafka Connect Lifecycle

This document defines the runtime architecture, scaling model, delivery-guarantee contract, and **7-step Kafka Connect Source lifecycle** of **`kafka-connect-sap-source`**.

## Primary Integration Use Cases

| Use Case | Architectural Mechanism |
|---|---|
| **Real-time SAP delta streaming** | Replaces nightly batch extracts with continuous polling behind a transport-agnostic `SapClient` port (`MockSapClient` for local dev/tests; JCo/RFC, IDoc, and OData adapters in production). |
| **Parallel ingestion across SAP objects** | `SapSourceConnector.taskConfigs()` assigns configured objects (`VBAK`, `BUT000`, `MARA`) round-robin across tasks, capped at `sap.objects.size` so no idle tasks are allocated. |
| **Per-entity ordering & idempotent sinks** | Kafka record keys use `(sap_system_id, sap_object, doc_id)` so every `C`/`U`/`D` event for the same SAP document routes to the same partition for ordered, idempotent downstream upserts. |
| **Restart-safe delta resume** | Composite watermark cursors `(updated_at_epoch_ms, doc_id)` persist in `_connect-offsets` under deterministic sorted `LinkedHashMap` keys, eliminating silent reloads across JVM restarts. |
| **Fault isolation & forensic DLQ replay** | Non-retryable `PoisonRecordError` records follow explicit `error.policy` (`fail` / `skip` / `dlq`); the default `dlq` policy preserves raw payloads and error headers in `sap.dev.dlq` without stalling valid traffic. |
| **Multi-SID / multi-client isolation** | Connect source partition keys scope `(sap_client, sap_object, sap_system_id)` to isolate offsets across SAP systems and clients (`100`, `800`). Kafka record keys currently scope `(sap_system_id, sap_object, doc_id)` — include `sap_client` in `KeySchema` (and `topic.prefix` per client) if ingesting multiple clients of the same SID into shared topics. |

---

## High-Level Runtime Topology (with 7-Step Lifecycle)

```mermaid
flowchart LR
    subgraph Client["Operator / CI"]
        REST["HTTP REST Client\nPOST /connectors (port 8083)"]
    end

    subgraph SAP["SAP Source Layer (Port / Adapter)"]
        direction TB
        Port["SapClient (Port Trait)\nfetchChanges()"]
        Mock["MockSapClient\n(Active: dev & tests)"]
        JCo["Planned: JCo / RFC Adapter\n(CDHDR, BAPI, Z_DELTA_EXTRACT)"]
        OData["Planned: OData / IDoc Adapter\n(S/4HANA delta tokens)"]
        Port --> Mock
        Port -. extension .-> JCo
        Port -. extension .-> OData
    end

    subgraph Worker["Kafka Connect Distributed Worker (port 8083)"]
        direction TB
        subgraph Plugin["Isolated Plugin ClassLoader (sap-source/*.jar)"]
            Cfg["SapSourceConfig\nConfigDef & cross-field validation"]
            Conn["SapSourceConnector\nvalidate() & taskConfigs()"]
            T0["SapSourceTask #0\nSALES_ORDER / VBAK (ORDERS05)"]
            T1["SapSourceTask #1\nBUSINESS_PARTNER / BUT000 (DEBMAS07)"]
            T2["SapSourceTask #2\nMATERIAL / MARA (MATMAS05)"]
            RB["RecordBuilder\nSourceRecord + Schema / Struct"]
            JMX["SapConnectorMetrics\nPer-task JMX MBean"]
        end
        Runtime["Connect Runtime (WorkerSourceTask)\nJsonConverter + Producer + OffsetFlush"]

        Cfg --> Conn
        Conn -->|"Step 3: partition work"| T0
        Conn -->|"Step 3: partition work"| T1
        Conn -->|"Step 3: partition work"| T2
        T0 & T1 & T2 -->|"Step 5: build records"| RB
        RB -->|"SourceRecord batch"| Runtime
        T0 & T1 & T2 --> JMX
    end

    subgraph Kafka["Apache Kafka 4.4.0 (KRaft — kafka:29092 internal / localhost:9092 external)"]
        direction TB
        subgraph Internal["Connect Internal Topics (RF=1 dev, RF=3 prod)"]
            CConf["_connect-configs\nConnector & task configs"]
            COff["_connect-offsets\nComposite watermark cursors"]
            CStat["_connect-status\nRUNNING / PAUSED / FAILED"]
        end
        subgraph Domain["Target Business & DLQ Topics (3p dev, 6p+ prod)"]
            SO["sap.dev.sales-orders"]
            BP["sap.dev.business-partners"]
            MAT["sap.dev.materials"]
            DLQ["sap.dev.dlq\n(Poison records + error headers)"]
        end
    end

    REST -->|"POST sap-source-connector.json"| CConf
    CConf -->|"Step 1: read configs"| Conn
    Conn -.->|"Step 2: validate config"| Cfg
    T0 & T1 & T2 -->|"Step 4: poll delta"| Port
    Runtime -->|"Step 6: produce valid records"| SO
    Runtime -->|"Step 6: produce valid records"| BP
    Runtime -->|"Step 6: produce valid records"| MAT
    Runtime -->|"Step 6: error.policy = dlq"| DLQ
    Runtime <-->|"Step 7: read / flush (updated_at, doc_id)"| COff
    Conn -.->|"connector state"| CStat
    T0 & T1 & T2 -.->|"task state"| CStat

    click Conn "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceConnector.scala" "Open SapSourceConnector.scala" _blank
    click Cfg "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/config/SapSourceConfig.scala" "Open SapSourceConfig.scala" _blank
    click T0 "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala" "Open SapSourceTask.scala" _blank
    click T1 "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala" "Open SapSourceTask.scala" _blank
    click T2 "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala" "Open SapSourceTask.scala" _blank
    click Port "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/client/SapClient.scala" "Open SapClient.scala" _blank
    click Mock "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/client/MockSapClient.scala" "Open MockSapClient.scala" _blank
    click RB "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/mapping/RecordBuilder.scala" "Open RecordBuilder.scala" _blank
    click JMX "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/metrics/SapConnectorMetrics.scala" "Open SapConnectorMetrics.scala" _blank
    click COff "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/domain/SapCursor.scala" "Open SapCursor.scala" _blank
    click CConf "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/connect/worker/connect-distributed.properties" "Open connect-distributed.properties" _blank
    click REST "https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/connect/connectors/sap-source-connector.json" "Open sap-source-connector.json" _blank
```

> **Runtime boundary note:** `SapSourceTask` never instantiates a Kafka producer directly. It returns `SourceRecord` instances to Kafka Connect's `WorkerSourceTask`, which owns serialization (`JsonConverter`), broker production, retries/acks, `commitRecord()` callbacks, and periodic offset flushing (`offset.flush.interval.ms=5000`).

> **Internal topic naming:** [`connect/worker/connect-distributed.properties`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/connect/worker/connect-distributed.properties) defines `_connect-configs`, `_connect-offsets`, and `_connect-status` (leading underscore).

---

## The 7-Step Lifecycle Mapped to Source Code

| Step | Kafka Connect Responsibility | Implementation in This Repo | Architectural Rationale |
|---|---|---|---|
| **1** | Workers read connector configs from `_connect-configs` | [`connect-distributed.properties`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/connect/worker/connect-distributed.properties) + [`sap-source-connector.json`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/connect/connectors/sap-source-connector.json) | Configs survive worker restarts and scale cleanly across distributed worker nodes |
| **2** | Worker instantiates `SapSourceConnector` and runs validation | [`SapSourceConnector.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceConnector.scala) + [`SapSourceConfig.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/config/SapSourceConfig.scala) | Fail-fast single-field + cross-field validation (`dlq.topic` required for `error.policy=dlq`), automatic `Password` masking |
| **3** | Connector assigns work across tasks (`taskConfigs(maxTasks)`) | [`SapSourceConnector.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceConnector.scala) + [`SapObject.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/domain/SapObject.scala) | Deterministic round-robin assignment capped at `sap.objects.size` (`#0 VBAK`, `#1 BUT000`, `#2 MARA`) — no idle tasks |
| **4** | Tasks poll delta changes from `SapClient` past restored cursor | [`SapSourceTask.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala) + [`SapClient.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/client/SapClient.scala) + [`MockSapClient.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/client/MockSapClient.scala) | Isolates SAP protocol specifics behind a testable port; swap to JCo/RFC or OData without touching Connect code |
| **5** | Events map to `SourceRecord`s with typed `Schema` / `Struct` | [`RecordBuilder.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/mapping/RecordBuilder.scala) + [`SapChangeEvent.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/domain/SapChangeEvent.scala) | Versioned contracts (`SapChangeKey` v1, `SapChangeValue` v1, `SapDlqValue` v1) + tracing headers (`connector.name`, `sap.table`, `sap.idoc.type`) |
| **6** | `WorkerSourceTask` converts and produces to target or DLQ topic | [`RecordBuilder.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/mapping/RecordBuilder.scala) + [`ErrorPolicy.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/config/ErrorPolicy.scala) | Poison records never stall healthy business flows and remain replayable with full forensic context |
| **7** | `WorkerSourceTask` flushes acked watermarks to `_connect-offsets` | [`SapCursor.scala`](https://github.com/MbarekDev-Lab/kafka-connect-sap-source/blob/main/src/main/scala/io/github/mbarekdevlab/connect/sap/domain/SapCursor.scala) | Persists `(updated_at_epoch_ms, doc_id)` under sorted `LinkedHashMap` keys so restarts resume deterministically |

---

## Scaling, Partitioning & Delivery Trade-Offs

| Dimension | Current Design | Production Evolution / Trade-Off |
|---|---|---|
| **Parallelism unit** | One `SapObject` per task (`tasks.max = 3` for 3 objects) | For high-volume single tables (e.g., `VBAK`), shard further by `sap_client` (`MANDT`), company code (`BUKRS`), or document-number range |
| **Ordering guarantee** | Per-document ordering via key `(sap_system_id, sap_object, doc_id)` | Cross-object causal ordering (e.g., `BUSINESS_PARTNER` before `SALES_ORDER`) is intentionally avoided; downstream joins handle eventual consistency |
| **Delivery semantics** | **At-least-once** (`exactlyOnceSupport() = UNSUPPORTED`, KIP-618) | Honest contract: SAP delta APIs here lack transactional snapshots. Downstream BI/DWH sinks achieve effective exactly-once via idempotent upsert on record key |
| **Wire format** | `JsonConverter` with `schemas.enable=true` (zero extra infra in dev) | Trades payload size for local portability; switch to `AvroConverter` / `ProtobufConverter` + Schema Registry in production |
| **Plugin isolation** | Directory-staged JARs (`connect-api` as `Provided`, JVM 17 bytecode) | Avoids shaded uber-JAR `ServiceLoader`/Jackson clashes; proprietary `sapjco3.jar` + native libs mount externally |
| **Kafka listeners** | Dual listeners: `kafka:29092` (`INTERNAL`) / `localhost:9092` (`EXTERNAL`) | Prevents containerized Connect workers from resolving `localhost` to themselves while keeping host `sbt` tools working |

---

## Related Documents
- [02 — Code Walkthrough & Runtime Interactions](02-code-walkthrough-from-scratch.md)
- [03 — Error Handling Semantics & Architecture Review Outline](03-error-handling-and-presentation.md)
- [ADR-0001: Composite Watermark Offset Strategy](../adr/0001-composite-watermark-offset-strategy.md)
- [ADR-0003: Kafka Connect Plugin Isolation](../adr/0003-kafka-connect-plugin-isolation.md)
