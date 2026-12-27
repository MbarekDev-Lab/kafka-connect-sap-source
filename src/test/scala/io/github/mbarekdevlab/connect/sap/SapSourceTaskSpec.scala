package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.client.{FetchBatch, MockSapClient, SapClient}
import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig
import io.github.mbarekdevlab.connect.sap.domain.{SapChangeEvent, SapCursor, SapError, SapObject}
import io.github.mbarekdevlab.connect.sap.mapping.RecordBuilder
import java.util.{Collection => JCollection, HashMap => JHashMap, Map => JMap}
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.errors.{ConnectException, RetriableException}
import org.apache.kafka.connect.source.SourceTaskContext
import org.apache.kafka.connect.storage.OffsetStorageReader
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

final class SapSourceTaskSpec extends AnyFunSuite with Matchers:

  private def stubContext(storedOffsets: Map[JMap[String, Object], JMap[String, ?]]): SourceTaskContext =
    val reader = new OffsetStorageReader:
      override def offset[T](partition: JMap[String, T]): JMap[String, Object] =
        storedOffsets
          .getOrElse(partition.asInstanceOf[JMap[String, Object]], null)
          .asInstanceOf[JMap[String, Object]]

      override def offsets[T](partitions: JCollection[JMap[String, T]]): JMap[JMap[String, T], JMap[String, Object]] =
        val out = new JHashMap[JMap[String, T], JMap[String, Object]]()
        partitions.asScala.foreach(p => out.put(p, offset(p)))
        out

    new SourceTaskContext:
      override def configs(): JMap[String, String] = new JHashMap[String, String]()
      override def offsetStorageReader(): OffsetStorageReader = reader
      override def pluginMetrics(): org.apache.kafka.common.metrics.PluginMetrics = null

  private def baseProps(overrides: (String, String)*): JHashMap[String, String] =
    val map = new JHashMap[String, String]()
    map.put(SapSourceConnector.ConnectorNameConfig, "test-sap-source")
    map.put(SapSourceConnector.TaskIdConfig, "task-0")
    map.put(SapSourceConfig.SapSystemIdConfig, "DEV")
    map.put(SapSourceConfig.SapClientConfig, "100")
    map.put(SapSourceConfig.SapObjectsConfig, "SALES_ORDER")
    map.put(SapSourceConfig.TopicPrefixConfig, "sap")
    map.put(SapSourceConfig.ErrorPolicyConfig, "dlq")
    map.put(SapSourceConfig.DlqTopicConfig, "sap.dlq")
    map.put(SapSourceConfig.PollIntervalMsConfig, "50")
    map.put(SapSourceConfig.BatchSizeConfig, "10")
    map.put(SapSourceConfig.RetryBackoffMsConfig, "50")
    map.put(SapSourceConfig.RetryMaxBackoffMsConfig, "200")
    map.put(SapSourceConfig.MaxConsecutiveRetriesConfig, "2")
    overrides.foreach { case (k, v) => map.put(k, v) }
    map

  private def scriptedClient(responses: List[Either[SapError, FetchBatch]]): (SapClient, mutable.ListBuffer[SapCursor]) =
    val queue = mutable.Queue.from(responses)
    val seenCursors = mutable.ListBuffer.empty[SapCursor]
    val client = new SapClient:
      override def fetchChanges(
          sapObject: SapObject,
          afterCursor: SapCursor,
          maxBatchSize: Int
      ): Either[SapError, FetchBatch] =
        seenCursors += afterCursor
        if queue.nonEmpty then queue.dequeue() else Right(FetchBatch(Vector.empty))
    (client, seenCursors)

  test("resumes cleanly from committed composite cursor and handles same-timestamp ties without skipping"):
    val mock = new MockSapClient("DEV", "100", seedRecordsPerObject = 5, clockMs = () => 1735689610000L)
    val firstTask = new SapSourceTask(_ => mock, () => 1735689605000L, _ => ())
    firstTask.initialize(stubContext(Map.empty))
    firstTask.start(baseProps(SapSourceConfig.BatchSizeConfig -> "3"))

    val firstBatch = firstTask.poll().asScala.toList
    firstBatch should have size 3
    // Verify records 0 and 1 share the same timestamp yet have strictly increasing docIds
    val c0 = SapCursor.fromOffsetMap(firstBatch(0).sourceOffset()).toOption.flatten.get
    val c1 = SapCursor.fromOffsetMap(firstBatch(1).sourceOffset()).toOption.flatten.get
    c0.updatedAtEpochMs shouldBe c1.updatedAtEpochMs
    c1.isAfter(c0) shouldBe true
    firstTask.stop()

    // Resume a brand-new task from the last offset produced by batch 1
    val part = SapCursor.sourcePartition("DEV", "100", SapObject.SalesOrder)
    val resumeOffset = firstBatch.last.sourceOffset()
    val secondTask = new SapSourceTask(_ => mock, () => 1735689606000L, _ => ())
    secondTask.initialize(stubContext(Map(part -> resumeOffset)))
    secondTask.start(baseProps(SapSourceConfig.BatchSizeConfig -> "10"))

    val secondBatch = secondTask.poll().asScala.toList
    secondBatch should have size 2
    val ids1 = firstBatch.map(_.key().asInstanceOf[Struct].getString("doc_id"))
    val ids2 = secondBatch.map(_.key().asInstanceOf[Struct].getString("doc_id"))
    ids1.intersect(ids2) shouldBe empty
    (ids1 ++ ids2).distinct should have size 5
    secondTask.stop()

  test("transient error throws RetriableException with exponential backoff and does not advance cursor"):
    val sleeps = mutable.ListBuffer.empty[Long]
    val (client, seen) = scriptedClient(
      List(
        Left(SapError.TransientSapError("RFC timeout 1")),
        Left(SapError.TransientSapError("RFC timeout 2")),
        Left(SapError.TransientSapError("RFC timeout 3"))
      )
    )
    val task = new SapSourceTask(_ => client, () => 1000L, ms => sleeps += ms)
    task.initialize(stubContext(Map.empty))
    task.start(baseProps())

    an[RetriableException] should be thrownBy task.poll()
    an[RetriableException] should be thrownBy task.poll()
    // 3rd consecutive failure exceeds maxConsecutiveRetries=2 -> fatal ConnectException
    an[ConnectException] should be thrownBy task.poll()

    sleeps.toList shouldBe List(50L, 100L)
    seen.distinct shouldBe List(SapCursor.Initial)
    task.metricsSnapshot.getRetriableErrorsTotal shouldBe 3L
    task.metricsSnapshot.getFatalErrorsTotal shouldBe 1L
    task.stop()

  test("poison record with error.policy=dlq emits DLQ record with diagnostic headers and advances cursor"):
    val poison = SapError.PoisonRecordError(
      sapObject = SapObject.SalesOrder,
      docId = "VBAK-00000002",
      cursor = SapCursor(1735689601000L, "VBAK-00000002"),
      rawPayload = """{"broken":true}""",
      message = "Malformed IDoc",
      errorCode = "IDOC_PARSE_ERROR"
    )
    val valid = SapChangeEvent(
      sapSystemId = "DEV",
      sapClientNumber = "100",
      sapObject = SapObject.SalesOrder,
      docId = "VBAK-00000003",
      idocNumber = "0000000100000003",
      operation = io.github.mbarekdevlab.connect.sap.domain.OperationType.Update,
      updatedAtEpochMs = 1735689602000L,
      payloadJson = """{"NETWR":1200}"""
    )
    val (client, _) = scriptedClient(List(Right(FetchBatch(Vector(Left(poison), Right(valid))))))
    val task = new SapSourceTask(_ => client, () => 1735689603000L, _ => ())
    task.initialize(stubContext(Map.empty))
    task.start(baseProps(SapSourceConfig.ErrorPolicyConfig -> "dlq"))

    val records = task.poll().asScala.toList
    records should have size 2

    val dlq = records.head
    dlq.topic() shouldBe "sap.dlq"
    dlq.headers().lastWithName(RecordBuilder.HeaderErrorCode).value() shouldBe "IDOC_PARSE_ERROR"
    dlq.headers().lastWithName(RecordBuilder.HeaderConnectorName).value() shouldBe "test-sap-source"

    val data = records(1)
    data.topic() shouldBe "sap.sales-orders"
    data.headers().lastWithName(RecordBuilder.HeaderConnectorName).value() shouldBe "test-sap-source"
    task.currentCursorFor(SapObject.SalesOrder) shouldBe Some(valid.cursor)
    task.metricsSnapshot.getDlqRecordsTotal shouldBe 1L
    task.metricsSnapshot.getRecordsPolledTotal shouldBe 1L

    val meta = new RecordMetadata(new TopicPartition("sap.sales-orders", 0), 0L, 0, 0L, 0, 0)
    task.commitRecord(data, meta)
    task.metricsSnapshot.getRecordsCommittedTotal shouldBe 1L
    task.stop()

  test("poison record with error.policy=skip drops record and advances cursor"):
    val poison = SapError.PoisonRecordError(
      sapObject = SapObject.SalesOrder,
      docId = "VBAK-00000001",
      cursor = SapCursor(1735689600000L, "VBAK-00000001"),
      rawPayload = "bad",
      message = "Corrupt segment"
    )
    val (client, _) = scriptedClient(List(Right(FetchBatch(Vector(Left(poison))))))
    val task = new SapSourceTask(_ => client, () => 1735689601000L, _ => ())
    task.initialize(stubContext(Map.empty))
    task.start(baseProps(SapSourceConfig.ErrorPolicyConfig -> "skip", SapSourceConfig.DlqTopicConfig -> ""))

    task.poll() shouldBe null
    task.currentCursorFor(SapObject.SalesOrder) shouldBe Some(poison.cursor)
    task.metricsSnapshot.getSkippedRecordsTotal shouldBe 1L
    task.stop()

  test("poison record with error.policy=fail throws ConnectException immediately"):
    val poison = SapError.PoisonRecordError(
      sapObject = SapObject.SalesOrder,
      docId = "VBAK-00000001",
      cursor = SapCursor(1735689600000L, "VBAK-00000001"),
      rawPayload = "bad",
      message = "Corrupt segment"
    )
    val (client, _) = scriptedClient(List(Right(FetchBatch(Vector(Left(poison))))))
    val task = new SapSourceTask(_ => client, () => 1735689601000L, _ => ())
    task.initialize(stubContext(Map.empty))
    task.start(baseProps(SapSourceConfig.ErrorPolicyConfig -> "fail", SapSourceConfig.DlqTopicConfig -> ""))

    an[ConnectException] should be thrownBy task.poll()
    task.metricsSnapshot.getFatalErrorsTotal shouldBe 1L
    task.stop()

  test("corrupted offset in OffsetStorageReader fails fast on start and unregisters JMX MBean"):
    val part = SapCursor.sourcePartition("DEV", "100", SapObject.SalesOrder)
    val badOffset = JMap.of[String, Object](SapCursor.UpdatedAtKey, "not-a-number", SapCursor.DocIdKey, "X")
    val task = new SapSourceTask(_ => new MockSapClient("DEV", "100"), () => 0L, _ => ())
    task.initialize(stubContext(Map(part -> badOffset)))

    an[ConnectException] should be thrownBy task.start(baseProps())
    val mbeanServer = java.lang.management.ManagementFactory.getPlatformMBeanServer
    mbeanServer.isRegistered(task.metricsSnapshot.objectName) shouldBe false

  test("MockSapClient rate-limits live events, bounds retention, and resumes docId monotonically"):
    var nowMs = 1735689700000L
    val mock = new MockSapClient(
      sapSystemId = "DEV",
      sapClientNumber = "100",
      seedRecordsPerObject = 0,
      liveEventIntervalMs = 1500L,
      maxRetainedRecordsPerObject = 3,
      clockMs = () => nowMs
    )
    val resumed = SapCursor(1735689690000L, "VBAK-00000042")

    // First live event after resume gets VBAK-00000043 (no docId regression)
    val b1 = mock.fetchChanges(SapObject.SalesOrder, resumed, 10).toOption.get.items
    b1 should have size 1
    val c1 = b1.head.toOption.get.cursor
    c1.docId shouldBe "VBAK-00000043"

    // Immediate next poll before 1500ms returns empty (so task sleeps poll.interval.ms)
    nowMs += 500L
    mock.fetchChanges(SapObject.SalesOrder, c1, 10).toOption.get.items shouldBe empty

    // Emit 5 more spaced ticks and verify retained buffer never exceeds cap (3)
    var cursor = c1
    for _ <- 1 to 5 do
      nowMs += 1500L
      val items = mock.fetchChanges(SapObject.SalesOrder, cursor, 10).toOption.get.items
      items should have size 1
      cursor = items.head.toOption.get.cursor

    cursor.docId shouldBe "VBAK-00000048"
    mock.retainedCountFor(SapObject.SalesOrder) should be <= 3

  test("multi-object poll preserves ConsecutiveRetries gauge when another object succeeds"):
    val failingThenHealthy = new SapClient:
      override def fetchChanges(
          sapObject: SapObject,
          afterCursor: SapCursor,
          maxBatchSize: Int
      ): Either[SapError, FetchBatch] =
        sapObject match
          case SapObject.SalesOrder => Left(SapError.TransientSapError("RFC timeout"))
          case _                    => Right(FetchBatch(Vector.empty))

    val task = new SapSourceTask(_ => failingThenHealthy, () => 1000L, _ => ())
    task.initialize(stubContext(Map.empty))
    task.start(baseProps(SapSourceConfig.SapObjectsConfig -> "SALES_ORDER,MATERIAL"))

    an[RetriableException] should be thrownBy task.poll()
    task.metricsSnapshot.getConsecutiveRetries shouldBe 1
    task.stop()
