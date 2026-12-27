# Operations Runbook: SAP Source Connector

Target audience: Platform engineers, consultants, and on-call operators running `SapSourceConnector` on Apache Kafka Connect 4.x.

## 1. Build & Start Local Stack

```bash
# 1. Run unit & property-based tests
sbt test

# 2. Stage isolated Kafka Connect plugin under target/connect-plugin/sap-source
sbt stageConnectPlugin

# 3. Start KRaft broker + Kafka Connect distributed worker
docker compose up -d

# 4. Verify Connect discovered the SAP plugin
curl -s http://localhost:8083/connector-plugins | jq '.[].class'
```

Expected output includes `io.github.mbarekdevlab.connect.sap.SapSourceConnector`.

## 2. Deploy & Manage Connector

```bash
# Validate config before deploying
curl -s -X PUT http://localhost:8083/connector-plugins/SapSourceConnector/config/validate \
  -H "Content-Type: application/json" \
  -d "$(jq '.config' connect/connectors/sap-source-connector.json)" | jq '.error_count'

# Deploy connector
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connect/connectors/sap-source-connector.json | jq

# Check connector & task states
curl -s http://localhost:8083/connectors/sap-dev-source/status | jq

# Pause / Resume / Restart failed task
curl -X PUT http://localhost:8083/connectors/sap-dev-source/pause
curl -X PUT http://localhost:8083/connectors/sap-dev-source/resume
curl -X POST http://localhost:8083/connectors/sap-dev-source/tasks/0/restart
```

## 3. Inspect Topics & DLQ Events

```bash
# Consume sales order events
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic sap.dev.sales-orders \
  --from-beginning --formatter-property print.headers=true --max-messages 5

# Consume dead-letter events
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic sap.dev.dlq \
  --from-beginning --formatter-property print.headers=true --max-messages 5
```

## 4. Inspect & Reset Offsets (Kafka 4.x REST API)

```bash
# View committed composite watermark cursors
curl -s http://localhost:8083/connectors/sap-dev-source/offsets | jq

# Stop connector before mutating offsets (Kafka Connect requirement)
curl -X PUT http://localhost:8083/connectors/sap-dev-source/stop

# Delete/reset offsets (triggers full initial reload on next resume)
curl -X DELETE http://localhost:8083/connectors/sap-dev-source/offsets

# Resume connector
curl -X PUT http://localhost:8083/connectors/sap-dev-source/resume
```

## 5. JMX Metrics Reference

ObjectName pattern:
`io.github.mbarekdevlab.connect.sap:type=SapSourceTask,connector="<name>",task="<task-id>"`

| Metric Attribute | Type | Meaning / Alerting Hint |
|---|---|---|
| `RecordsPolledTotal` | Counter | Valid SAP domain events emitted to Kafka |
| `RecordsCommittedTotal` | Counter | Records acknowledged by Kafka broker (`commitRecord`) |
| `DlqRecordsTotal` | Counter | Poison records routed to `dlq.topic` — alert on sudden spikes |
| `SkippedRecordsTotal` | Counter | Poison records dropped under `error.policy=skip` |
| `RetriableErrorsTotal` | Counter | Transient SAP/RFC errors triggering backoff |
| `FatalErrorsTotal` | Counter | Fatal errors causing task transition to `FAILED` |
| `LastPollDurationMs` | Gauge | Latency of most recent `poll()` cycle |
| `LastCursorEpochMs` | Gauge | High-water SAP event timestamp processed by the task |
| `ConsecutiveRetries` | Gauge | Current streak against `retry.max.consecutive` |

## 6. Troubleshooting Guide

| Symptom | Likely Cause | Action |
|---|---|---|
| Plugin missing from `/connector-plugins` | `sbt stageConnectPlugin` not run before `docker compose up` | Run `sbt stageConnectPlugin && docker compose restart kafka-connect` |
| Task stays `FAILED` with `Corrupted stored offset` | Manual offset edit wrote invalid type or negative timestamp | Inspect `/connectors/<name>/offsets`, stop connector, fix via `PATCH /offsets` or reset |
| Task stays `FAILED` after retry exhaustion | SAP system down longer than `retry.max.consecutive` window | Verify SAP RFC/network health, then `POST /tasks/<id>/restart` |
| `dlq.topic` validation error | `error.policy=dlq` with empty/invalid `dlq.topic` | Provide a valid topic name or switch `error.policy` to `skip`/`fail` |
| Container cannot reach Kafka broker | Client pointing to `localhost:9092` inside Docker | Containerized clients must use `kafka:29092` (`INTERNAL` listener) |
