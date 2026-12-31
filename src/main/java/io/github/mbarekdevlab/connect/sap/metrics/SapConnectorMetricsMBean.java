package io.github.mbarekdevlab.connect.sap.metrics;

/**
 * JMX MBean interface exposed per running {@code SapSourceTask}.
 *
 * <p>Scrapeable by Prometheus JMX Exporter, Datadog, or Confluent Telemetry without
 * coupling connector code to any specific monitoring vendor.
 */
public interface SapConnectorMetricsMBean {
  long getRecordsPolledTotal();

  long getRecordsCommittedTotal();

  long getDlqRecordsTotal();

  long getSkippedRecordsTotal();

  long getRetriableErrorsTotal();

  long getFatalErrorsTotal();

  long getLastPollDurationMs();

  long getLastCursorEpochMs();

  int getConsecutiveRetries();
}
