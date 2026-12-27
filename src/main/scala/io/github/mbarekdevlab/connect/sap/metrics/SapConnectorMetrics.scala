package io.github.mbarekdevlab.connect.sap.metrics

import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import javax.management.ObjectName
import org.slf4j.LoggerFactory

/** Thread-safe JMX metrics registry scoped to one connector task instance. */
final class SapConnectorMetrics(connectorName: String, taskId: String) extends SapConnectorMetricsMBean:
  private val logger = LoggerFactory.getLogger(classOf[SapConnectorMetrics])

  private val recordsPolledTotal = new AtomicLong(0L)
  private val recordsCommittedTotal = new AtomicLong(0L)
  private val dlqRecordsTotal = new AtomicLong(0L)
  private val skippedRecordsTotal = new AtomicLong(0L)
  private val retriableErrorsTotal = new AtomicLong(0L)
  private val fatalErrorsTotal = new AtomicLong(0L)
  private val lastPollDurationMs = new AtomicLong(0L)
  private val lastCursorEpochMs = new AtomicLong(0L)
  private val consecutiveRetries = new AtomicInteger(0)

  private val safeConnector = ObjectName.quote(connectorName)
  private val safeTask = ObjectName.quote(taskId)
  val objectName: ObjectName =
    new ObjectName(s"io.github.mbarekdevlab.connect.sap:type=SapSourceTask,connector=$safeConnector,task=$safeTask")

  @volatile private var registered = false

  def register(): Unit =
    val server = ManagementFactory.getPlatformMBeanServer
    try
      if server.isRegistered(objectName) then server.unregisterMBean(objectName)
      server.registerMBean(this, objectName)
      registered = true
      logger.debug("Registered JMX MBean {}", objectName)
    catch
      case ex: Exception =>
        logger.warn("Failed to register JMX MBean {}: {}", objectName, ex.getMessage)

  def unregister(): Unit =
    if registered then
      val server = ManagementFactory.getPlatformMBeanServer
      try
        if server.isRegistered(objectName) then server.unregisterMBean(objectName)
        logger.debug("Unregistered JMX MBean {}", objectName)
      catch
        case ex: Exception =>
          logger.warn("Failed to unregister JMX MBean {}: {}", objectName, ex.getMessage)
      finally
        registered = false

  def recordPolled(count: Long): Unit = recordsPolledTotal.addAndGet(count)
  def recordCommitted(): Unit = recordsCommittedTotal.incrementAndGet()
  def recordDlq(): Unit = dlqRecordsTotal.incrementAndGet()
  def recordSkipped(): Unit = skippedRecordsTotal.incrementAndGet()
  def recordRetriableError(currentConsecutive: Int): Unit =
    retriableErrorsTotal.incrementAndGet()
    consecutiveRetries.set(currentConsecutive)
  def setConsecutiveRetries(currentConsecutive: Int): Unit = consecutiveRetries.set(currentConsecutive)
  def resetConsecutiveRetries(): Unit = consecutiveRetries.set(0)
  def recordFatalError(): Unit = fatalErrorsTotal.incrementAndGet()
  def recordPollDurationMs(durationMs: Long): Unit = lastPollDurationMs.set(durationMs)
  def recordCursorEpochMs(epochMs: Long): Unit =
    lastCursorEpochMs.updateAndGet(prev => math.max(prev, epochMs))

  override def getRecordsPolledTotal: Long = recordsPolledTotal.get()
  override def getRecordsCommittedTotal: Long = recordsCommittedTotal.get()
  override def getDlqRecordsTotal: Long = dlqRecordsTotal.get()
  override def getSkippedRecordsTotal: Long = skippedRecordsTotal.get()
  override def getRetriableErrorsTotal: Long = retriableErrorsTotal.get()
  override def getFatalErrorsTotal: Long = fatalErrorsTotal.get()
  override def getLastPollDurationMs: Long = lastPollDurationMs.get()
  override def getLastCursorEpochMs: Long = lastCursorEpochMs.get()
  override def getConsecutiveRetries: Int = consecutiveRetries.get()
