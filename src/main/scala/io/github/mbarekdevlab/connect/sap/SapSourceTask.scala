package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.client.{SapClient, SapClientFactory}
import io.github.mbarekdevlab.connect.sap.config.{ErrorPolicy, SapSourceConfig}
import io.github.mbarekdevlab.connect.sap.domain.{SapCursor, SapError, SapObject}
import io.github.mbarekdevlab.connect.sap.mapping.RecordBuilder
import io.github.mbarekdevlab.connect.sap.metrics.SapConnectorMetrics
import java.time.Instant
import java.util.{ArrayList => JArrayList, List => JList, Map => JMap}
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.connect.errors.{ConnectException, RetriableException}
import org.apache.kafka.connect.source.{SourceRecord, SourceTask}
import org.slf4j.{LoggerFactory, MDC}
import scala.collection.mutable
import scala.compiletime.uninitialized
import scala.util.control.NonFatal

/** Kafka Connect `SourceTask` driving delta polling for one or more assigned [[SapObject]]s.
  *
  * Key guarantees:
  * - Restores composite watermark cursor `(updatedAtEpochMs, docId)` per `(SID, client, object)`
  *   from Kafka Connect's `OffsetStorageReader` on startup.
  * - Tracks in-memory high-water cursors advanced per emitted record (including skipped/DLQ
  *   poison records) so polls never replay already-accepted records within a running task.
  * - Classifies failures into retryable (`RetriableException` + capped exponential backoff),
  *   poison-record (`fail` / `skip` / `dlq`), and fatal (`ConnectException`).
  * - Exposes per-task JMX MBeans and MDC-enriched SLF4J logs.
  */
final class SapSourceTask(
    clientFactory: SapSourceConfig => SapClient,
    clockMs: () => Long,
    sleeper: Long => Unit
) extends SourceTask:

  /** Required public no-arg constructor for Kafka Connect reflection instantiation. */
  def this() = this(
    clientFactory = SapClientFactory.create,
    clockMs = () => Instant.now().toEpochMilli,
    sleeper = millis => if millis > 0L then Thread.sleep(millis)
  )

  private val logger = LoggerFactory.getLogger(classOf[SapSourceTask])

  @volatile private var stopping = false
  private var config: SapSourceConfig = uninitialized
  private var client: SapClient = uninitialized
  private var metrics: SapConnectorMetrics = uninitialized
  private var connectorName: String = "sap-source"
  private var taskId: String = "task-0"
  private val cursors = mutable.Map.empty[SapObject, SapCursor]
  private val consecutiveRetries = mutable.Map.empty[SapObject, Int]

  override def version(): String = SapSourceConnector.Version

  override def start(props: JMap[String, String]): Unit =
    stopping = false
    config = new SapSourceConfig(props)
    connectorName = Option(props.get(SapSourceConnector.ConnectorNameConfig))
      .orElse(Option(props.get("name")))
      .getOrElse(s"sap-source-${config.sapSystemId.toLowerCase}")
    taskId = Option(props.get(SapSourceConnector.TaskIdConfig)).getOrElse("task-0")

    withMdc {
      metrics = new SapConnectorMetrics(connectorName, taskId)
      metrics.register()
      try
        client = clientFactory(config)
        restoreOffsets()
        logger.info(
          "Started SapSourceTask objects={} batchSize={} errorPolicy={} dlqTopic='{}'",
          config.sapObjects.map(_.code).mkString(","),
          config.batchSize,
          config.errorPolicy.value,
          config.dlqTopic
        )
      catch
        case NonFatal(ex) =>
          try
            if client != null then client.close()
          finally
            if metrics != null then metrics.unregister()
          throw ex
    }

  private def restoreOffsets(): Unit =
    val reader = Option(context).flatMap(c => Option(c.offsetStorageReader()))
    config.sapObjects.foreach { obj =>
      val partition = SapCursor.sourcePartition(config.sapSystemId, config.sapClientNumber, obj)
      val restored = reader.flatMap(r => Option(r.offset(partition))) match
        case Some(offsetMap) =>
          SapCursor.fromOffsetMap(offsetMap) match
            case Right(Some(cursor)) =>
              logger.info("Resuming {} from committed offset {}", obj.code, cursor)
              cursor
            case Right(None) =>
              logger.info("Starting {} from initial cursor (empty offset map)", obj.code)
              SapCursor.Initial
            case Left(err) =>
              throw new ConnectException(s"Corrupted stored offset for ${obj.code}: $err")
        case None =>
          logger.info("Starting {} from initial cursor (no committed offset)", obj.code)
          SapCursor.Initial

      cursors.put(obj, restored)
      consecutiveRetries.put(obj, 0)
      metrics.recordCursorEpochMs(restored.updatedAtEpochMs)
    }

  override def poll(): JList[SourceRecord] =
    if stopping then return null

    withMdc {
      val pollStartMs = clockMs()
      val emitted = new JArrayList[SourceRecord]()
      var firstRetriable: Option[RetriableException] = None

      for obj <- config.sapObjects if !stopping do
        val currentCursor = cursors.getOrElse(obj, SapCursor.Initial)
        client.fetchChanges(obj, currentCursor, config.batchSize) match
          case Right(batch) =>
            consecutiveRetries.put(obj, 0)
            updateMaxConsecutiveRetriesMetric()
            batch.items.foreach {
              case Right(event) =>
                val rec = RecordBuilder.buildDataRecord(event, config.topicFor(obj), clockMs(), connectorName)
                emitted.add(rec)
                cursors.put(obj, event.cursor)
                metrics.recordCursorEpochMs(event.updatedAtEpochMs)
                metrics.recordPolled(1L)

              case Left(poison) =>
                handlePoisonRecord(poison, emitted)
            }

          case Left(err: SapError.TransientSapError) =>
            val retries = consecutiveRetries.getOrElse(obj, 0) + 1
            consecutiveRetries.put(obj, retries)
            metrics.recordRetriableError(currentMaxConsecutiveRetries)

            if config.maxConsecutiveRetries > 0 && retries > config.maxConsecutiveRetries then
              metrics.recordFatalError()
              val fatal = new ConnectException(
                s"Exceeded max consecutive retries (${config.maxConsecutiveRetries}) for ${obj.code}: ${err.message}",
                err.cause.orNull
              )
              logger.error("Escalating transient error to fatal ConnectException", fatal)
              throw fatal

            val backoffMs = computeBackoffMs(retries)
            logger.warn(
              "Transient SAP error for {} (code={}, retry={}/{}), backing off {} ms: {}",
              obj.code,
              err.errorCode,
              retries,
              if config.maxConsecutiveRetries == 0 then "unlimited" else config.maxConsecutiveRetries.toString,
              backoffMs,
              err.message
            )
            // Keep cursor unchanged so the next poll retries the exact same watermark.
            if emitted.isEmpty && firstRetriable.isEmpty then
              firstRetriable = Some(new RetriableException(err.message, err.cause.orNull))
            sleepSafely(backoffMs)

          case Left(err: SapError.PoisonRecordError) =>
            handlePoisonRecord(err, emitted)

          case Left(err: SapError.FatalSapError) =>
            metrics.recordFatalError()
            logger.error("Fatal SAP error (code={}): {}", err.errorCode, err.message)
            throw new ConnectException(err.message, err.cause.orNull)

      metrics.recordPollDurationMs(math.max(0L, clockMs() - pollStartMs))

      if !emitted.isEmpty then emitted
      else
        firstRetriable match
          case Some(retriable) => throw retriable
          case None =>
            sleepSafely(config.pollIntervalMs)
            null
    }

  private def handlePoisonRecord(
      poison: SapError.PoisonRecordError,
      emitted: JList[SourceRecord]
  ): Unit =
    config.errorPolicy match
      case ErrorPolicy.Fail =>
        metrics.recordFatalError()
        logger.error("Poison record encountered for {} docId={} with error.policy=fail: {}", poison.sapObject.code, poison.docId, poison.message)
        throw new ConnectException(poison.message, poison.cause.orNull)

      case ErrorPolicy.Skip =>
        cursors.put(poison.sapObject, poison.cursor)
        metrics.recordCursorEpochMs(poison.cursor.updatedAtEpochMs)
        metrics.recordSkipped()
        logger.warn("Skipped poison record for {} docId={} (code={}): {}", poison.sapObject.code, poison.docId, poison.errorCode, poison.message)

      case ErrorPolicy.Dlq =>
        val dlqRecord = RecordBuilder.buildDlqRecord(
          error = poison,
          sapSystemId = config.sapSystemId,
          sapClientNumber = config.sapClientNumber,
          dlqTopic = config.dlqTopic,
          connectorName = connectorName,
          failedAtEpochMs = clockMs()
        )
        emitted.add(dlqRecord)
        cursors.put(poison.sapObject, poison.cursor)
        metrics.recordCursorEpochMs(poison.cursor.updatedAtEpochMs)
        metrics.recordDlq()
        logger.warn(
          "Routed poison record for {} docId={} to DLQ topic {} (code={})",
          poison.sapObject.code,
          poison.docId,
          config.dlqTopic,
          poison.errorCode
        )

  private def currentMaxConsecutiveRetries: Int =
    if consecutiveRetries.isEmpty then 0 else consecutiveRetries.values.max

  private def updateMaxConsecutiveRetriesMetric(): Unit =
    metrics.setConsecutiveRetries(currentMaxConsecutiveRetries)

  private def computeBackoffMs(retryAttempt: Int): Long =
    val exponent = math.min(retryAttempt - 1, 20)
    val raw = config.retryBackoffMs.toDouble * math.pow(2.0, exponent.toDouble)
    math.min(config.retryMaxBackoffMs.toDouble, raw).toLong

  private def sleepSafely(millis: Long): Unit =
    if !stopping && millis > 0L then
      try sleeper(millis)
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          stopping = true

  override def commitRecord(record: SourceRecord, metadata: RecordMetadata): Unit =
    if metrics != null then metrics.recordCommitted()
    if metadata != null && logger.isDebugEnabled then
      logger.debug(
        "Committed record topic={} partition={} offset={}",
        metadata.topic(),
        metadata.partition(),
        metadata.offset()
      )

  override def stop(): Unit =
    stopping = true
    withMdc {
      logger.info("Stopping SapSourceTask")
      try
        if client != null then client.close()
      finally
        if metrics != null then metrics.unregister()
    }

  private def withMdc[A](block: => A): A =
    val prevConnector = MDC.get("connector")
    val prevTask = MDC.get("task")
    MDC.put("connector", connectorName)
    MDC.put("task", taskId)
    try block
    finally
      if prevConnector == null then MDC.remove("connector") else MDC.put("connector", prevConnector)
      if prevTask == null then MDC.remove("task") else MDC.put("task", prevTask)

  // Package-private accessor for verifying in-memory high-water mark in unit tests.
  private[sap] def currentCursorFor(sapObject: SapObject): Option[SapCursor] =
    cursors.get(sapObject)

  private[sap] def metricsSnapshot: SapConnectorMetrics = metrics
