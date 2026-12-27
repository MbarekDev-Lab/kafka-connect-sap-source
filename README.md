# Scala Kafka Data Streams & SAP Kafka Connect Plugin

> **Kurzfassung (DE):** Referenzprojekt in Scala 3 und Apache Kafka 4.4 (KRaft) für produktionsnahe Event-Streaming-Pipelines – mit Fokus auf einem eigenen **Kafka-Connect-Source-Plugin für SAP-Delta-Extraktion** (Composite-Watermark-Offset-Management, Klassifizierung von Fehlern & DLQ-Routing, JMX-Metriken, ScalaTest/ScalaCheck-Suite und Betriebs-Runbook). Code und technische Dokumentation sind gemäß Team-Standard auf Englisch verfasst.

---

Event-driven data streaming repository built with **Scala 3**, **Apache Kafka 4.4.0 (KRaft)**, and **Kafka Connect**, demonstrating production patterns for reliable SAP-to-Kafka integration.

## What's Inside

1. **Custom Kafka Connect Source Plugin** (`io.github.mbarekdevlab.connect.sap`)
   - `SapSourceConnector`: `ConfigDef` groups, `Password` masking, cross-field `validate()`, round-robin task partitioning capped at object count, explicit KIP-618 `exactlyOnceSupport()` contract.
   - `SapSourceTask`: Composite watermark cursor `(updated_at_epoch_ms, doc_id)` stored in Connect's offset store, `RetriableException` with capped exponential backoff, source-side poison-record policy (`fail` / `skip` / `dlq` with headers), MDC-enriched SLF4J logging, and per-task JMX MBeans.
   - `SapClient` port/adapter: Decouples Connect lifecycle from SAP transport (`MockSapClient` simulates RFC/IDoc deltas with same-timestamp ties and fault injection; ready for JCo/RFC, IDoc, or OData adapters).
2. **Distributed Kafka Connect Worker Stack** ([docker-compose.yml](docker-compose.yml))
   - Dual-listener KRaft broker (`INTERNAL://kafka:29092`, `EXTERNAL://localhost:9092`) with persistence and healthchecks.
   - `kafka-connect` worker on `localhost:8083` loading the isolated plugin directory staged by `sbt stageConnectPlugin`.
3. **Standalone Kafka Client Apps**
   - `ProducerApp` & `ConsumerApp` (baseline Scala 3 Kafka client examples).
4. **Automated Tests (ScalaTest + ScalaCheck)**
   - Property-based tests for cursor ordering/round-tripping and task partitioning invariants.
   - Unit/lifecycle tests covering cold start vs offset resume across timestamp ties, retry backoff & escalation, `dlq`/`skip`/`fail` policies, JMX counters, and corrupted offsets.
5. **Architecture & Ops Documentation**
   - [Architecture Overview](docs/architecture.md)
   - [Operations Runbook](docs/operations-runbook.md)
   - [ADR-0001: Composite Watermark Offset Strategy](docs/adr/0001-composite-watermark-offset-strategy.md)
   - [ADR-0002: Source-Side Error Handling and DLQ](docs/adr/0002-source-error-handling-and-dlq.md)
   - [ADR-0003: Kafka Connect Plugin Isolation](docs/adr/0003-kafka-connect-plugin-isolation.md)
   - [Postmortem: Offset Restart Stability & Runtime Hardening (2026-12-27)](docs/postmortems/2026-12-27-connect-offset-restart-and-mock-backpressure.md)

## Quickstart

Prerequisites: JDK 17+, sbt, Docker

```bash
# 1. Run tests (ScalaTest + ScalaCheck)
sbt test

# 2. Package & stage the isolated Kafka Connect plugin
sbt stageConnectPlugin

# 3. Start Kafka (KRaft) + Kafka Connect distributed worker
docker compose up -d

# 4. Deploy the mock SAP Source Connector (with simulated poison records to demonstrate DLQ)
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connect/connectors/sap-source-connector.json

# 5. Check connector status & committed watermark offsets
curl -s http://localhost:8083/connectors/sap-dev-source/status
curl -s http://localhost:8083/connectors/sap-dev-source/offsets
```

See the [Operations Runbook](docs/operations-runbook.md) for consuming topics/DLQ records, offset resets, JMX metrics, and troubleshooting.

### Standalone Producer / Consumer Demo

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic fancy-topic --partitions 3

# Terminal 1
sbt "runMain io.github.mbarekdevlab.kafka.consumer.ConsumerApp"
# Terminal 2
sbt "runMain io.github.mbarekdevlab.kafka.producer.ProducerApp"
```

## Roadmap
- [ ] **SAP Transport Adapter:** Add SAP JCo / OData implementation behind `SapClient`
- [ ] **Integration Tests:** Testcontainers-based regression suite against a real Kafka + Connect worker
- [ ] **Stream Processing:** Kafka Streams Java-DSL topology (KIP-1244) for validation, enrichment, and routing
- [ ] **Observability Stack:** Prometheus JMX Exporter + Grafana dashboards in Docker Compose
- [ ] **CI/CD:** GitHub Actions / Jenkins pipeline with static analysis (SonarQube / WartRemover) and plugin artifact publishing
