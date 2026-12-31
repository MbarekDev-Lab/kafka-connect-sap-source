package io.github.mbarekdevlab.connect.sap;

import io.github.mbarekdevlab.connect.sap.client.FetchBatch;
import io.github.mbarekdevlab.connect.sap.client.SapClient;
import io.github.mbarekdevlab.connect.sap.client.SapClientFactory;
import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import io.github.mbarekdevlab.connect.sap.mapping.RecordBuilder;
import io.github.mbarekdevlab.connect.sap.metrics.SapConnectorMetrics;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Kafka Connect {@link SourceTask} driving delta polling for one or more assigned {@link SapObject}s.
 *
 * <p>Key guarantees:
 * <ul>
 *   <li>Restores composite watermark cursor {@code (updatedAtEpochMs, docId)} per
 *       {@code (SID, client, object)} from Kafka Connect's {@link OffsetStorageReader} on startup.
 *   <li>Tracks in-memory high-water cursors advanced per emitted record (including skipped/DLQ
 *       poison records) so polls never replay already-accepted records within a running task.
 *   <li>Classifies failures into retryable ({@link RetriableException} + capped exponential backoff),
 *       poison-record ({@code fail} / {@code skip} / {@code dlq}), and fatal ({@link ConnectException}).
 *   <li>Exposes per-task JMX MBeans and MDC-enriched SLF4J logs.
 * </ul>
 */
public final class SapSourceTask extends SourceTask {
  private static final Logger LOGGER = LoggerFactory.getLogger(SapSourceTask.class);

  private final Function<SapSourceConfig, SapClient> clientFactory;
  private final LongSupplier clockMs;
  private final LongConsumer sleeper;

  private volatile boolean stopping = false;
  private SapSourceConfig config;
  private SapClient client;
  private SapConnectorMetrics metrics;
  private String connectorName = "sap-source";
  private String taskId = "task-0";
  private final Map<SapObject, SapCursor> cursors = new HashMap<>();
  private final Map<SapObject, Integer> consecutiveRetries = new HashMap<>();

  /** Required public no-arg constructor for Kafka Connect reflection instantiation. */
  public SapSourceTask() {
    this(
        SapClientFactory::create,
        () -> Instant.now().toEpochMilli(),
        millis -> {
          if (millis > 0L) {
            try {
              Thread.sleep(millis);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        });
  }

  /** Package-private/testable constructor allowing injected client factory, clock, and sleeper. */
  SapSourceTask(
      Function<SapSourceConfig, SapClient> clientFactory,
      LongSupplier clockMs,
      LongConsumer sleeper) {
    this.clientFactory = clientFactory;
    this.clockMs = clockMs;
    this.sleeper = sleeper;
  }

  @Override
  public String version() {
    return SapSourceConnector.VERSION;
  }

  @Override
  public void start(Map<String, String> props) {
    this.stopping = false;
    this.config = new SapSourceConfig(props);
    String nameFromTask = props.get(SapSourceConnector.CONNECTOR_NAME_CONFIG);
    String nameFromProps = props.get("name");
    this.connectorName =
        nameFromTask != null
            ? nameFromTask
            : (nameFromProps != null
                ? nameFromProps
                : "sap-source-" + config.sapSystemId().toLowerCase(Locale.ROOT));
    this.taskId = props.getOrDefault(SapSourceConnector.TASK_ID_CONFIG, "task-0");

    withMdc(
        () -> {
          this.metrics = new SapConnectorMetrics(connectorName, taskId);
          this.metrics.register();
          try {
            this.client = clientFactory.apply(config);
            restoreOffsets();
            LOGGER.info(
                "Started SapSourceTask objects={} batchSize={} errorPolicy={} dlqTopic='{}'",
                config.sapObjects().stream().map(SapObject::code).collect(Collectors.joining(",")),
                config.batchSize(),
                config.errorPolicy().value(),
                config.dlqTopic());
          } catch (RuntimeException ex) {
            try {
              if (this.client != null) {
                this.client.close();
              }
            } finally {
              if (this.metrics != null) {
                this.metrics.unregister();
              }
            }
            throw ex;
          }
          return null;
        });
  }

  private void restoreOffsets() {
    OffsetStorageReader reader = context != null ? context.offsetStorageReader() : null;
    for (SapObject obj : config.sapObjects()) {
      Map<String, Object> partition =
          SapCursor.sourcePartition(config.sapSystemId(), config.sapClientNumber(), obj);
      Map<String, Object> offsetMap = reader != null ? reader.offset(partition) : null;
      SapCursor restored;
      if (offsetMap != null) {
        switch (SapCursor.fromOffsetMap(offsetMap)) {
          case SapCursor.DecodeResult.Loaded loaded -> {
            LOGGER.info("Resuming {} from committed offset {}", obj.code(), loaded.cursor());
            restored = loaded.cursor();
          }
          case SapCursor.DecodeResult.Empty ignored -> {
            LOGGER.info("Starting {} from initial cursor (empty offset map)", obj.code());
            restored = SapCursor.INITIAL;
          }
          case SapCursor.DecodeResult.Corrupted corrupted ->
              throw new ConnectException(
                  "Corrupted stored offset for " + obj.code() + ": " + corrupted.reason());
        }
      } else {
        LOGGER.info("Starting {} from initial cursor (no committed offset)", obj.code());
        restored = SapCursor.INITIAL;
      }

      cursors.put(obj, restored);
      consecutiveRetries.put(obj, 0);
      metrics.recordCursorEpochMs(restored.updatedAtEpochMs());
    }
  }

  @Override
  public List<SourceRecord> poll() {
    if (stopping) {
      return null;
    }

    return withMdc(
        () -> {
          long pollStartMs = clockMs.getAsLong();
          List<SourceRecord> emitted = new ArrayList<>();
          RetriableException firstRetriable = null;

          for (SapObject obj : config.sapObjects()) {
            if (stopping) {
              break;
            }
            SapCursor currentCursor = cursors.getOrDefault(obj, SapCursor.INITIAL);
            SapClient.FetchResult result =
                client.fetchChanges(obj, currentCursor, config.batchSize());
            switch (result) {
              case SapClient.FetchResult.Success success -> {
                consecutiveRetries.put(obj, 0);
                updateMaxConsecutiveRetriesMetric();
                for (FetchBatch.Item item : success.batch().items()) {
                  switch (item) {
                    case FetchBatch.Item.Valid valid -> {
                      var event = valid.event();
                      SourceRecord rec =
                          RecordBuilder.buildDataRecord(
                              event, config.topicFor(obj), clockMs.getAsLong(), connectorName);
                      emitted.add(rec);
                      cursors.put(obj, event.cursor());
                      metrics.recordCursorEpochMs(event.updatedAtEpochMs());
                      metrics.recordPolled(1L);
                    }
                    case FetchBatch.Item.Poison poison -> handlePoisonRecord(poison.error(), emitted);
                  }
                }
              }
              case SapClient.FetchResult.Failure failure -> {
                switch (failure.error()) {
                  case SapError.TransientSapError err -> {
                    int retries = consecutiveRetries.getOrDefault(obj, 0) + 1;
                    consecutiveRetries.put(obj, retries);
                    metrics.recordRetriableError(currentMaxConsecutiveRetries());

                    if (config.maxConsecutiveRetries() > 0
                        && retries > config.maxConsecutiveRetries()) {
                      metrics.recordFatalError();
                      ConnectException fatal =
                          new ConnectException(
                              "Exceeded max consecutive retries ("
                                  + config.maxConsecutiveRetries()
                                  + ") for "
                                  + obj.code()
                                  + ": "
                                  + err.message(),
                              err.cause().orElse(null));
                      LOGGER.error("Escalating transient error to fatal ConnectException", fatal);
                      throw fatal;
                    }

                    long backoffMs = computeBackoffMs(retries);
                    LOGGER.warn(
                        "Transient SAP error for {} (code={}, retry={}/{}), backing off {} ms: {}",
                        obj.code(),
                        err.errorCode(),
                        retries,
                        config.maxConsecutiveRetries() == 0
                            ? "unlimited"
                            : Integer.toString(config.maxConsecutiveRetries()),
                        backoffMs,
                        err.message());
                    // Keep cursor unchanged so the next poll retries the exact same watermark.
                    if (emitted.isEmpty() && firstRetriable == null) {
                      firstRetriable =
                          new RetriableException(err.message(), err.cause().orElse(null));
                    }
                    sleepSafely(backoffMs);
                  }
                  case SapError.PoisonRecordError err -> handlePoisonRecord(err, emitted);
                  case SapError.FatalSapError err -> {
                    metrics.recordFatalError();
                    LOGGER.error("Fatal SAP error (code={}): {}", err.errorCode(), err.message());
                    throw new ConnectException(err.message(), err.cause().orElse(null));
                  }
                }
              }
            }
          }

          metrics.recordPollDurationMs(Math.max(0L, clockMs.getAsLong() - pollStartMs));

          if (!emitted.isEmpty()) {
            return emitted;
          } else if (firstRetriable != null) {
            throw firstRetriable;
          } else {
            sleepSafely(config.pollIntervalMs());
            return null;
          }
        });
  }

  private void handlePoisonRecord(SapError.PoisonRecordError poison, List<SourceRecord> emitted) {
    switch (config.errorPolicy()) {
      case FAIL -> {
        metrics.recordFatalError();
        LOGGER.error(
            "Poison record encountered for {} docId={} with error.policy=fail: {}",
            poison.sapObject().code(),
            poison.docId(),
            poison.message());
        throw new ConnectException(poison.message(), poison.cause().orElse(null));
      }
      case SKIP -> {
        cursors.put(poison.sapObject(), poison.cursor());
        metrics.recordCursorEpochMs(poison.cursor().updatedAtEpochMs());
        metrics.recordSkipped();
        LOGGER.warn(
            "Skipped poison record for {} docId={} (code={}): {}",
            poison.sapObject().code(),
            poison.docId(),
            poison.errorCode(),
            poison.message());
      }
      case DLQ -> {
        SourceRecord dlqRecord =
            RecordBuilder.buildDlqRecord(
                poison,
                config.sapSystemId(),
                config.sapClientNumber(),
                config.dlqTopic(),
                connectorName,
                clockMs.getAsLong());
        emitted.add(dlqRecord);
        cursors.put(poison.sapObject(), poison.cursor());
        metrics.recordCursorEpochMs(poison.cursor().updatedAtEpochMs());
        metrics.recordDlq();
        LOGGER.warn(
            "Routed poison record for {} docId={} to DLQ topic {} (code={})",
            poison.sapObject().code(),
            poison.docId(),
            config.dlqTopic(),
            poison.errorCode());
      }
    }
  }

  private int currentMaxConsecutiveRetries() {
    return consecutiveRetries.values().stream().mapToInt(Integer::intValue).max().orElse(0);
  }

  private void updateMaxConsecutiveRetriesMetric() {
    metrics.setConsecutiveRetries(currentMaxConsecutiveRetries());
  }

  private long computeBackoffMs(int retryAttempt) {
    int exponent = Math.min(retryAttempt - 1, 20);
    double raw = config.retryBackoffMs() * Math.pow(2.0, exponent);
    return (long) Math.min((double) config.retryMaxBackoffMs(), raw);
  }

  private void sleepSafely(long millis) {
    if (!stopping && millis > 0L) {
      sleeper.accept(millis);
      if (Thread.currentThread().isInterrupted()) {
        stopping = true;
      }
    }
  }

  @Override
  public void commitRecord(SourceRecord record, RecordMetadata metadata) {
    if (metrics != null) {
      metrics.recordCommitted();
    }
    if (metadata != null && LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          "Committed record topic={} partition={} offset={}",
          metadata.topic(),
          metadata.partition(),
          metadata.offset());
    }
  }

  @Override
  public void stop() {
    stopping = true;
    withMdc(
        () -> {
          LOGGER.info("Stopping SapSourceTask");
          try {
            if (client != null) {
              client.close();
            }
          } finally {
            if (metrics != null) {
              metrics.unregister();
            }
          }
          return null;
        });
  }

  private <T> T withMdc(java.util.function.Supplier<T> block) {
    String prevConnector = MDC.get("connector");
    String prevTask = MDC.get("task");
    MDC.put("connector", connectorName);
    MDC.put("task", taskId);
    try {
      return block.get();
    } finally {
      if (prevConnector == null) {
        MDC.remove("connector");
      } else {
        MDC.put("connector", prevConnector);
      }
      if (prevTask == null) {
        MDC.remove("task");
      } else {
        MDC.put("task", prevTask);
      }
    }
  }

  /** Package-private accessor for verifying in-memory high-water mark in unit tests. */
  SapCursor currentCursorFor(SapObject sapObject) {
    return cursors.get(sapObject);
  }

  /** Package-private accessor for verifying JMX metrics in unit tests. */
  SapConnectorMetrics metricsSnapshot() {
    return metrics;
  }
}
