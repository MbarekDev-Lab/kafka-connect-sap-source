# Engineering Postmortem & Remediation Report: Kafka Connect Offset Stability & Runtime Hardening

- **Date:** 2026-12-27
- **System:** `kafka-connect-sap-source` (`v0.1.0-SNAPSHOT`) on Apache Kafka `4.4.0` (KRaft)
- **Status:** Resolved & Verified (1 open REST observability follow-up noted below)
- **Audience:** Backend engineers, Kafka Connect maintainers, and PR reviewers

---

## 1. Executive Summary

Live end-to-end verification against Apache Kafka Connect `4.4.0` surfaced **one critical production-class correctness bug**, **two resource/availability bugs**, and **four maintainability/observability defects** that unit tests alone had not exposed:

| # | Severity | Issue | Root Cause | Status |
|---|---|---|---|---|
| 1 | **Critical** | Silent offset loss & full reload on every worker JVM restart | `java.util.Map.of(...)` randomizes iteration order per JVM restart (`SALT32L`), producing divergent JSON keys in `_connect-offsets` | Fixed & Verified |
| 2 | **High** | Tight poll spin (~200 events/s/task) & unbounded heap growth (OOM risk) | `MockSapClient` synthesized events unconditionally on empty delta and retained all records forever in `ArrayBuffer` | Fixed & Verified |
| 3 | **High** | `kafka-connect` container permanently marked `unhealthy` | Healthcheck called `curl`, which is absent from `apache/kafka:4.4.0` (BusyBox `wget` only) | Fixed (`af74de1`) |
| 4 | **Medium** | `doc_id` sequence regression after restart | `MockSapClient` reset `perObjectSeq` to `0` and re-seeded `2025-01-01` data on resume | Fixed & Verified |
| 5 | **Medium** | Multi-object JMX `ConsecutiveRetries` gauge masked active failures | Healthy object in the same `poll()` called `resetConsecutiveRetries()` globally | Fixed & Unit-Tested |
| 6 | **Medium** | JMX MBean / client resource leak on failed `start()` | `metrics.register()` executed before `clientFactory()` / `restoreOffsets()` with no failure cleanup | Fixed & Unit-Tested |
| 7 | **Low** | Header/config drift & deprecated CLI flag | Missing `connector.name` on data records; untrimmed config strings; Kafka 4.4 `--property` deprecation | Fixed & Verified |

**Outcome:** After remediation, the suite grew from 23 to **26 passing tests** (ScalaTest + ScalaCheck, 160 ms), live polling stabilized at **1 event / `1.5s`** (poison records every **12.0s** exact), and **all 3 tasks resumed from their exact committed composite watermarks** across a full `kafka-connect` JVM restart.

---

## 2. Diagnostic Timeline (UTC)

| Time | Observation | Significance |
|---|---|---|
| `01:31:11` | Initial boot: tasks 0/1/2 start from `SapCursor.Initial` | Baseline cold start |
| `01:42:07` | Offsets reach `MARA-00129528`, `BUT000-00130916`, `VBAK-00130487` | Proved tight poll spin (~200 events/s/task) |
| `01:45:16` | Connector paused at `MARA-00147973`, `BUT000-00149534`, `VBAK-00149000` | High-water marks persisted prior to upgrade |
| `02:03:08` | After plugin restart, logs show `Starting ... from initial cursor (no committed offset)` | **Silent offset loss reproduced** |
| `02:07:00–02:08:12` | DLQ poison logs fire at `02:07:00`, `02:07:12`, `02:07:24`, `02:07:36`, `02:07:48`, `02:08:00`, `02:08:12` (`docId` 160→168→176→184→192→200→208) | **Rate-limit fix confirmed** (8 × 1.5s = 12.0s exact, 3–4 msgs per 5s commit) |
| `02:09:36` | Raw `_connect-offsets` key inspected: `["sap-dev-source",{"sap_client":"100","sap_system_id":"DEV","sap_object":"MATERIAL"}]` | Confirmed unstable JSON key order from `Map.of` |
| `02:12:53` | Clean stack cold start: `Starting ... from initial cursor (no committed offset)` | Post-fix baseline |
| `02:13:07` | After `docker compose restart kafka-connect`: **all 3 tasks log `Resuming ... from committed offset SapCursor(..., *-00000011)`** | **Restart persistence verified end-to-end** |

---

## 3. Root Cause Analysis & Fixes

### 3.1 Critical — Silent Offset Loss on JVM Restart (`Map.of` Salt)
- **Files:** `src/main/scala/io/github/mbarekdevlab/connect/sap/domain/SapCursor.scala`, `docs/adr/0001-composite-watermark-offset-strategy.md`
- **Root Cause:** `SapCursor.sourcePartition(...)` and `SapCursor.toOffsetMap` used `java.util.Map.of(...)`. OpenJDK's immutable map implementations iterate keys using a per-JVM randomized salt (`ImmutableCollections.SALT32L`). Kafka Connect's internal `JsonConverter` serializes `_connect-offsets` keys in map iteration order, without sorting map entries. Across JVM restarts, identical logical partitions produced different JSON key bytes:
  - Pre-restart REST view: `{"sap_system_id":"DEV","sap_client":"100","sap_object":"MATERIAL"}`
  - Post-restart raw key: `{"sap_client":"100","sap_system_id":"DEV","sap_object":"MATERIAL"}`
  - Result: `OffsetStorageReader.offset(partition)` returned `null`, triggering a silent full historical reload (a severe production incident for SAP RFC/IDoc tables).
- **Fix:** Replaced `JMap.of(...)` with `Collections.unmodifiableMap(new LinkedHashMap(...))` inserted in deterministic alphabetical key order:
  - `sourcePartition`: `["sap_client", "sap_object", "sap_system_id"]`
  - `toOffsetMap`: `["doc_id", "updated_at_epoch_ms"]`
- **Regression Test:** `SapCursorSpec` asserts exact `keySet()` iteration order for both maps.

### 3.2 High — Tight Poll Loop & Unbounded Memory Growth
- **Files:** `src/main/scala/io/github/mbarekdevlab/connect/sap/client/MockSapClient.scala`, `SapClientFactory.scala`
- **Root Cause:** When no seeded events remained after `afterCursor`, `MockSapClient.fetchChanges()` immediately generated and returned a synthetic record. Because `SapSourceTask.poll()` only sleeps `poll.interval.ms` on empty batches, each task spun continuously (~200 events/s), while appending every event permanently to a `mutable.ArrayBuffer` (guaranteed OOM in `-Xmx768M`).
- **Fix:**
  - Added `liveEventIntervalMs` (wired to `config.pollIntervalMs` in `SapClientFactory`) so `fetchChanges()` returns an empty batch between ticks and `SapSourceTask` sleeps properly.
  - Added `maxRetainedRecordsPerObject` (`1000`) eviction to keep heap usage strictly bounded.
- **Regression Test:** `SapSourceTaskSpec` verifies empty poll between ticks and `retainedCountFor <= maxRetainedRecordsPerObject`.

### 3.3 High — Container Healthcheck Tool Mismatch (`curl` vs BusyBox `wget`)
- **File:** `docker-compose.yml` (committed in `af74de1`)
- **Root Cause:** `apache/kafka:4.4.0` does not ship `curl`; only `/usr/bin/wget -> /bin/busybox` is present.
- **Fix:** Changed healthcheck to `wget -q --spider http://localhost:8083/connectors || exit 1`. Both containers now transition to `Healthy` (`kafka`: 2.4s, `kafka-connect`: 7.4s).

### 3.4 Medium — `doc_id` Sequence Regression on Resume
- **File:** `src/main/scala/io/github/mbarekdevlab/connect/sap/client/MockSapClient.scala`
- **Root Cause:** On restart with a committed cursor, `perObjectSeq` started at `0` and `ensureSeeded` inserted stale `2025-01-01` records, reusing prior `doc_id` values with newer timestamps.
- **Fix:** Added `syncSequenceWithCursor()` to seed `perObjectSeq` from the committed `doc_id` suffix and skip stale historical seeding when `afterCursor != SapCursor.Initial`.
- **Regression Test:** `SapSourceTaskSpec` verifies resuming from `VBAK-00000042` emits `VBAK-00000043` next.

### 3.5 Medium — Multi-Object JMX `ConsecutiveRetries` Gauge Masking
- **Files:** `src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala`, `SapConnectorMetrics.scala`
- **Root Cause:** In a task assigned multiple objects (e.g., `SALES_ORDER`, `MATERIAL`), a successful poll for `MATERIAL` called `metrics.resetConsecutiveRetries()`, zeroing the JMX gauge even while `SALES_ORDER` was still retrying toward fatal escalation.
- **Fix:** Added `setConsecutiveRetries(Int)` and set the gauge to `consecutiveRetries.values.max`.
- **Regression Test:** `SapSourceTaskSpec` verifies `getConsecutiveRetries == 1` when `SALES_ORDER` fails transiently and `MATERIAL` succeeds in the same `poll()`.

### 3.6 Medium — JMX MBean / Client Leak on Failed `start()`
- **File:** `src/main/scala/io/github/mbarekdevlab/connect/sap/SapSourceTask.scala`
- **Root Cause:** Kafka Connect does not invoke `stop()` if `start()` throws. Throwing from `restoreOffsets()` (e.g., corrupted offset) leaked the registered JMX MBean.
- **Fix:** Wrapped `clientFactory()` and `restoreOffsets()` in `try / catch NonFatal`, closing `client` and unregistering `metrics` before rethrowing.
- **Regression Test:** `SapSourceTaskSpec` asserts `mbeanServer.isRegistered(objectName) == false` after corrupted-offset startup failure.

### 3.7 Low — Tracing Header Consistency, Config Normalization & Kafka 4.4 CLI
- **Files:** `RecordBuilder.scala`, `SapSourceConfig.scala`, `docs/operations-runbook.md`
- Added `connector.name` header to domain data records to match DLQ records.
- Trimmed string getters in `SapSourceConfig` (`sapSystemId`, `sapClientNumber`, `sapClientMode`, `sapUsername`, `topicPrefix`, `dlqTopic`) to match `validateCrossField()` 1:1.
- Updated `kafka-console-consumer.sh` examples from deprecated `--property` to `--formatter-property`.

---

## 4. Verification Summary

### Automated Tests (`sbt "testOnly io.github.mbarekdevlab.connect.sap.*"`)
- `SapSourceConnectorSpec` — 4/4 passed
- `SapSourceConfigSpec` — 7/7 passed
- `SapCursorSpec` — 7/7 passed (includes deterministic `LinkedHashMap` key-order check & ScalaCheck properties)
- `SapSourceTaskSpec` — 8/8 passed (includes rate-limiting, bounded retention, monotonic resume, multi-object retries, MBean cleanup, `connector.name` header)
- **Total:** **26/26 passed** in `160 ms` (`-release:17 -deprecation -feature -unchecked -Wunused:all`)

### Live Verification Evidence
```text
[2026-12-27 02:12:53,298] INFO [sap-dev-source|task-1] Starting BUSINESS_PARTNER from initial cursor (no committed offset)
[2026-12-27 02:12:53,298] INFO [sap-dev-source|task-2] Starting MATERIAL from initial cursor (no committed offset)
[2026-12-27 02:12:53,298] INFO [sap-dev-source|task-0] Starting SALES_ORDER from initial cursor (no committed offset)
[2026-12-27 02:13:07,807] INFO [sap-dev-source|task-1] Resuming BUSINESS_PARTNER from committed offset SapCursor(1798337580955,BUT000-00000011)
[2026-12-27 02:13:07,807] INFO [sap-dev-source|task-2] Resuming MATERIAL from committed offset SapCursor(1798337580946,MARA-00000011)
[2026-12-27 02:13:07,807] INFO [sap-dev-source|task-0] Resuming SALES_ORDER from committed offset SapCursor(1798337580932,VBAK-00000011)
```

---

## 5. Known Open Follow-Up

- **REST `GET /connectors/sap-dev-source/offsets` returned `"offset": null`:**
  Although all three tasks reliably persisted and restored `SapCursor(..., *-00000011)` via `OffsetStorageReader`, the REST API response showed the three partition keys with `"offset": null` (ordered as `sap_system_id`, `sap_client`, `sap_object` by Connect's REST serialization). This warrants a dedicated follow-up check inspecting raw `_connect-offsets` records alongside Kafka Connect `4.4.0`'s REST offset-listing behavior before relying on `GET /offsets` in operational alerting or runbooks.

---

## 6. Team Review & PR Checklist for Future Connectors

1. **Never use `Map.of` / unordered `Map`s for Connect `sourcePartition` or `sourceOffset`:** Always wrap a `LinkedHashMap` with sorted keys and add a unit test asserting `keySet()` order.
2. **Always test a real JVM restart, not just in-process `task.stop()` / `task.start()`:** Serialization-order bugs in `_connect-offsets` only appear across separate JVMs.
3. **Never emit synthetic test data without backpressure or memory bounds:** Return empty batches between poll intervals so `SourceTask.poll()` respects `poll.interval.ms`.
4. **Always clean up MBeans and external clients on partial `start()` failure:** Kafka Connect does not call `stop()` after a failed `start()`.
5. **Scope retry gauges per partition/object and aggregate with `max`:** Prevent one healthy stream from masking an unhealthy sibling in multi-object tasks.
6. **Verify healthcheck binaries inside the exact target image:** Minimal images (like `apache/kafka:4.4.0`) omit `curl`.
