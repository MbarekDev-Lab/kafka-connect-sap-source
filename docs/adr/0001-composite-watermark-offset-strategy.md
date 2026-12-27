# ADR-0001: Composite Watermark Offset Strategy

## Status
Accepted

## Context
SAP delta sources (e.g., `CDHDR`, `VBAK` change timestamps, IDoc posting timestamps) commonly produce multiple records sharing the exact same timestamp during batch jobs or high-throughput postings.

Using only a timestamp watermark causes one of two bugs:
- Strict `>` skips records sharing the boundary timestamp (silent data loss).
- Inclusive `>=` loops forever when a full batch shares one timestamp.

## Decision
Represent every Kafka Connect source offset as a **composite cursor** `(updated_at_epoch_ms, doc_id)`:
- Source partition key: `(sap_client, sap_object, sap_system_id)` stored in an unmodifiable `LinkedHashMap` with sorted key order (never `java.util.Map.of(...)`, whose per-JVM randomized iteration salt causes Kafka Connect's JSON-serialized `_connect-offsets` keys to diverge across restarts and trigger silent full reloads).
- Strict total order: compare `updatedAtEpochMs` first, then lexicographically compare `docId`.
- On restart, `SapSourceTask.start()` reads the last committed map from `OffsetStorageReader`, validates types defensively (failing fast on corruption), and resumes strictly after that cursor.
- Combined with `sap_system_id + sap_object + doc_id` as the Kafka record key, downstream BI/DWH consumers can perform idempotent upserts under at-least-once delivery.

## Consequences
- Zero silent drops across batch timestamp ties (verified by property tests in `SapCursorSpec` and resume tests in `SapSourceTaskSpec`).
- `docId` values must be fixed-width or lexicographically sortable (e.g., zero-padded SAP `VBELN` / `DOCNUM`).
- Delivery guarantee is **at-least-once**; `SapSourceConnector.exactlyOnceSupport()` explicitly returns `UNSUPPORTED` (KIP-618) until the upstream SAP adapter supports transactional snapshots.
