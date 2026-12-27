package io.github.mbarekdevlab.connect.sap.client

import io.github.mbarekdevlab.connect.sap.domain.{OperationType, SapChangeEvent, SapCursor, SapError, SapObject}
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

/** Simulated SAP RFC/IDoc delta extractor for local development, demos, and automated tests.
  *
  * Features:
  * - Seeds historical change documents deterministically on first poll (including intentional
  *   same-timestamp ties to exercise composite watermark ordering).
  * - Rate-limits synthetic live deltas via `liveEventIntervalMs` so `SapSourceTask.poll()`
  *   sleeps `poll.interval.ms` instead of spinning in a tight loop.
  * - Bounds per-object in-memory retention to prevent unbounded heap growth on long runs.
  * - Seeds per-object sequence counters from any resumed `afterCursor` to avoid docId reuse.
  * - Supports configurable transient RFC failure and poison-record injection.
  */
final class MockSapClient(
    sapSystemId: String,
    sapClientNumber: String,
    seedRecordsPerObject: Int = 5,
    poisonEveryN: Int = 0,
    transientFailureEveryN: Int = 0,
    liveEventIntervalMs: Long = 1000L,
    maxRetainedRecordsPerObject: Int = 1000,
    clockMs: () => Long = () => Instant.now().toEpochMilli
) extends SapClient:

  private val fetchCounter = new AtomicInteger(0)
  private val globalEventSeq = new AtomicInteger(0)
  private val perObjectSeq = new ConcurrentHashMap[SapObject, AtomicInteger]()
  private val seededObjects = ConcurrentHashMap.newKeySet[SapObject]()
  private val lastLiveEventMs = new ConcurrentHashMap[SapObject, java.lang.Long]()
  private val store = new ConcurrentHashMap[SapObject, mutable.ArrayBuffer[Either[SapError.PoisonRecordError, SapChangeEvent]]]()
  private val baseEpochMs = 1735689600000L // 2025-01-01T00:00:00Z

  override def fetchChanges(
      sapObject: SapObject,
      afterCursor: SapCursor,
      maxBatchSize: Int
  ): Either[SapError, FetchBatch] =
    val attempt = fetchCounter.incrementAndGet()
    if transientFailureEveryN > 0 && attempt % transientFailureEveryN == 0 then
      return Left(
        SapError.TransientSapError(
          message = s"Simulated RFC_COMMUNICATION_FAILURE calling Z_DELTA_EXTRACT for ${sapObject.code} (attempt #$attempt)",
          errorCode = "RFC_COMMUNICATION_FAILURE"
        )
      )

    ensureSeeded(sapObject, afterCursor)

    val buffer = store.get(sapObject)
    val delta = buffer.synchronized {
      // Evict records already strictly at/below the committed cursor once buffer exceeds cap.
      if buffer.size > maxRetainedRecordsPerObject then
        val retained = buffer.filter(entry => cursorOf(entry).isAfter(afterCursor))
        buffer.clear()
        buffer ++= retained.takeRight(maxRetainedRecordsPerObject)

      val matching = buffer.iterator
        .filter(entry => cursorOf(entry).isAfter(afterCursor))
        .toVector
        .sortBy(cursorOf)
        .take(maxBatchSize)

      if matching.nonEmpty then
        matching
      else if maxBatchSize > 0 then
        val now = clockMs()
        val prev = Option(lastLiveEventMs.get(sapObject)).map(_.longValue()).getOrElse(Long.MinValue)
        val intervalElapsed = liveEventIntervalMs <= 0L || prev == Long.MinValue || (now - prev) >= liveEventIntervalMs

        if intervalElapsed then
          syncSequenceWithCursor(sapObject, afterCursor)
          val generated = nextEvent(sapObject, math.max(now, afterCursor.updatedAtEpochMs))
          lastLiveEventMs.put(sapObject, Long.box(now))
          buffer += generated
          if buffer.size > maxRetainedRecordsPerObject then
            buffer.remove(0, buffer.size - maxRetainedRecordsPerObject)

          if cursorOf(generated).isAfter(afterCursor) then Vector(generated) else Vector.empty
        else
          // Return empty batch so SapSourceTask sleeps `poll.interval.ms`.
          Vector.empty
      else
        Vector.empty
    }

    Right(FetchBatch(delta))

  private def cursorOf(entry: Either[SapError.PoisonRecordError, SapChangeEvent]): SapCursor =
    entry.fold(_.cursor, _.cursor)

  private def ensureSeeded(sapObject: SapObject, afterCursor: SapCursor): Unit =
    if seededObjects.add(sapObject) then
      syncSequenceWithCursor(sapObject, afterCursor)
      val buf = mutable.ArrayBuffer.empty[Either[SapError.PoisonRecordError, SapChangeEvent]]
      // Skip seeding stale historical records when resuming past them.
      if afterCursor == SapCursor.Initial then
        for i <- 0 until seedRecordsPerObject do
          // Deliberately pair records on identical timestamps to verify composite (ts, docId) tie-breaking
          val ts = baseEpochMs + ((i / 2) * 1000L)
          buf += nextEvent(sapObject, ts)
      store.put(sapObject, buf)

  private def syncSequenceWithCursor(sapObject: SapObject, cursor: SapCursor): Unit =
    val prefix = s"${sapObject.sapTable}-"
    if cursor.docId.startsWith(prefix) then
      cursor.docId.drop(prefix.length).toIntOption.foreach { parsedSeq =>
        val counter = perObjectSeq.computeIfAbsent(sapObject, _ => new AtomicInteger(0))
        counter.updateAndGet(current => math.max(current, parsedSeq))
      }

  private def nextEvent(
      sapObject: SapObject,
      timestampMs: Long
  ): Either[SapError.PoisonRecordError, SapChangeEvent] =
    val objCounter = perObjectSeq.computeIfAbsent(sapObject, _ => new AtomicInteger(0))
    val localSeq = objCounter.incrementAndGet()
    val globalSeq = globalEventSeq.incrementAndGet()
    val docId = f"${sapObject.sapTable}-$localSeq%08d"
    val idocNumber = f"${100000000L + globalSeq}%016d"
    val cursor = SapCursor(timestampMs, docId)

    if poisonEveryN > 0 && globalSeq % poisonEveryN == 0 then
      Left(
        SapError.PoisonRecordError(
          sapObject = sapObject,
          docId = docId,
          cursor = cursor,
          rawPayload = s"""{"docId":"$docId","corrupt_amount":"NOT_A_NUMBER","raw":true}""",
          message = s"Malformed SAP IDoc segment for ${sapObject.code} docId=$docId (simulated poison record)",
          errorCode = "IDOC_PARSE_ERROR"
        )
      )
    else
      val op =
        if localSeq == 1 then OperationType.Create
        else if localSeq % 7 == 0 then OperationType.Delete
        else OperationType.Update

      val payload = sapObject match
        case SapObject.SalesOrder =>
          s"""{"VBELN":"$docId","AUART":"OR","KUNNR":"0000100${localSeq % 10}","NETWR":${1000 + localSeq * 25},"WAERK":"EUR"}"""
        case SapObject.BusinessPartner =>
          s"""{"PARTNER":"$docId","NAME_ORG1":"Customer GmbH #$localSeq","LAND1":"DE","ORT01":"Stuttgart"}"""
        case SapObject.Material =>
          s"""{"MATNR":"$docId","MTART":"FERT","MEINS":"EA","MAKTX":"Industrial Sensor #$localSeq"}"""

      Right(
        SapChangeEvent(
          sapSystemId = sapSystemId,
          sapClientNumber = sapClientNumber,
          sapObject = sapObject,
          docId = docId,
          idocNumber = idocNumber,
          operation = op,
          updatedAtEpochMs = timestampMs,
          payloadJson = payload
        )
      )

  // Package-private accessor for verifying bounded retention in unit tests.
  private[sap] def retainedCountFor(sapObject: SapObject): Int =
    Option(store.get(sapObject)).map(buf => buf.synchronized(buf.size)).getOrElse(0)
