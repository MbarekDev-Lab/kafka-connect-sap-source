package io.github.mbarekdevlab.connect.sap.metrics

/** JMX MBean interface exposed per running `SapSourceTask`.
  *
  * Scrapeable by Prometheus JMX Exporter, Datadog, or Confluent Telemetry without
  * coupling connector code to any specific monitoring vendor.
  */
trait SapConnectorMetricsMBean:
  def getRecordsPolledTotal: Long
  def getRecordsCommittedTotal: Long
  def getDlqRecordsTotal: Long
  def getSkippedRecordsTotal: Long
  def getRetriableErrorsTotal: Long
  def getFatalErrorsTotal: Long
  def getLastPollDurationMs: Long
  def getLastCursorEpochMs: Long
  def getConsecutiveRetries: Int
