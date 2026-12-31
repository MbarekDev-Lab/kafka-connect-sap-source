package io.github.mbarekdevlab.connect.sap.metrics;

import java.lang.management.ManagementFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Thread-safe JMX metrics registry scoped to one connector task instance. */
public final class SapConnectorMetrics implements SapConnectorMetricsMBean {
  private static final Logger LOGGER = LoggerFactory.getLogger(SapConnectorMetrics.class);

  private final AtomicLong recordsPolledTotal = new AtomicLong(0L);
  private final AtomicLong recordsCommittedTotal = new AtomicLong(0L);
  private final AtomicLong dlqRecordsTotal = new AtomicLong(0L);
  private final AtomicLong skippedRecordsTotal = new AtomicLong(0L);
  private final AtomicLong retriableErrorsTotal = new AtomicLong(0L);
  private final AtomicLong fatalErrorsTotal = new AtomicLong(0L);
  private final AtomicLong lastPollDurationMs = new AtomicLong(0L);
  private final AtomicLong lastCursorEpochMs = new AtomicLong(0L);
  private final AtomicInteger consecutiveRetries = new AtomicInteger(0);

  private final ObjectName objectName;
  private volatile boolean registered = false;

  public SapConnectorMetrics(String connectorName, String taskId) {
    String safeConnector = ObjectName.quote(connectorName);
    String safeTask = ObjectName.quote(taskId);
    try {
      this.objectName =
          new ObjectName(
              "io.github.mbarekdevlab.connect.sap:type=SapSourceTask,connector="
                  + safeConnector
                  + ",task="
                  + safeTask);
    } catch (MalformedObjectNameException e) {
      throw new IllegalArgumentException(
          "Invalid JMX ObjectName for connector=" + connectorName + ", task=" + taskId, e);
    }
  }

  public ObjectName objectName() {
    return objectName;
  }

  public void register() {
    MBeanServer server = ManagementFactory.getPlatformMBeanServer();
    try {
      if (server.isRegistered(objectName)) {
        server.unregisterMBean(objectName);
      }
      server.registerMBean(this, objectName);
      registered = true;
      LOGGER.debug("Registered JMX MBean {}", objectName);
    } catch (Exception ex) {
      LOGGER.warn("Failed to register JMX MBean {}: {}", objectName, ex.getMessage());
    }
  }

  public void unregister() {
    if (registered) {
      MBeanServer server = ManagementFactory.getPlatformMBeanServer();
      try {
        if (server.isRegistered(objectName)) {
          server.unregisterMBean(objectName);
        }
        LOGGER.debug("Unregistered JMX MBean {}", objectName);
      } catch (Exception ex) {
        LOGGER.warn("Failed to unregister JMX MBean {}: {}", objectName, ex.getMessage());
      } finally {
        registered = false;
      }
    }
  }

  public void recordPolled(long count) {
    recordsPolledTotal.addAndGet(count);
  }

  public void recordCommitted() {
    recordsCommittedTotal.incrementAndGet();
  }

  public void recordDlq() {
    dlqRecordsTotal.incrementAndGet();
  }

  public void recordSkipped() {
    skippedRecordsTotal.incrementAndGet();
  }

  public void recordRetriableError(int currentConsecutive) {
    retriableErrorsTotal.incrementAndGet();
    consecutiveRetries.set(currentConsecutive);
  }

  public void setConsecutiveRetries(int currentConsecutive) {
    consecutiveRetries.set(currentConsecutive);
  }

  public void resetConsecutiveRetries() {
    consecutiveRetries.set(0);
  }

  public void recordFatalError() {
    fatalErrorsTotal.incrementAndGet();
  }

  public void recordPollDurationMs(long durationMs) {
    lastPollDurationMs.set(durationMs);
  }

  public void recordCursorEpochMs(long epochMs) {
    lastCursorEpochMs.updateAndGet(prev -> Math.max(prev, epochMs));
  }

  @Override
  public long getRecordsPolledTotal() {
    return recordsPolledTotal.get();
  }

  @Override
  public long getRecordsCommittedTotal() {
    return recordsCommittedTotal.get();
  }

  @Override
  public long getDlqRecordsTotal() {
    return dlqRecordsTotal.get();
  }

  @Override
  public long getSkippedRecordsTotal() {
    return skippedRecordsTotal.get();
  }

  @Override
  public long getRetriableErrorsTotal() {
    return retriableErrorsTotal.get();
  }

  @Override
  public long getFatalErrorsTotal() {
    return fatalErrorsTotal.get();
  }

  @Override
  public long getLastPollDurationMs() {
    return lastPollDurationMs.get();
  }

  @Override
  public long getLastCursorEpochMs() {
    return lastCursorEpochMs.get();
  }

  @Override
  public int getConsecutiveRetries() {
    return consecutiveRetries.get();
  }
}
