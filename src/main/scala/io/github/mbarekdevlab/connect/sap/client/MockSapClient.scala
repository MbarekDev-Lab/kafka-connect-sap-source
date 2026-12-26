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
  * - Generates incremental live deltas on subsequent polls.
  * - Supports configurable transient RFC failure and poison-record injection.
  */
final class MockSapClient(
    sapSystemId: String,
    sapClientNumber: String,
    seedRecordsPerObject: Int = 5,
    poisonEveryN: Int = 0,
    transientFailureEveryN: Int = 0,
    clockMs: () => Long = () => Instant.now().toEpochMilli
) extends SapClient:

  private val fetchCounter = new AtomicInteger(0)
  private val globalEventSeq = new AtomicInteger(0)
  private val perObjectSeq = new ConcurrentHashMap[SapObject, AtomicInteger]()
  private val seededObjects = ConcurrentHashMap.newKeySet[SapObject]()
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

    ensureSeeded(sapObject)

    val buffer = store.get(sapObject)
    val delta = buffer.synchronized {
      val matching = buffer.iterator
        .filter {
          case Right(ev)  => ev.cursor.isAfter(afterCursor)
          case Left(err)  => err.cursor.isAfter(afterCursor)
        }
        .toVector
        .sortBy {
          case Right(ev) => ev.cursor
          case Left(err) => err.cursor
        }
        .take(maxBatchSize)

      // When caught up, synthesize one new change event for live streaming demos
      if matching.isEmpty && maxBatchSize > 0 then
        val generated = nextEvent(sapObject, clockMs())
        buffer += generated
        val c = generated.fold(_.cursor, _.cursor)
        if c.isAfter(afterCursor) then Vector(generated) else Vector.empty
      else
        matching
    }

    Right(FetchBatch(delta))

  private def ensureSeeded(sapObject: SapObject): Unit =
    if seededObjects.add(sapObject) then
      val buf = mutable.ArrayBuffer.empty[Either[SapError.PoisonRecordError, SapChangeEvent]]
      for i <- 0 until seedRecordsPerObject do
        // Deliberately pair records on identical timestamps to verify composite (ts, docId) tie-breaking
        val ts = baseEpochMs + ((i / 2) * 1000L)
        buf += nextEvent(sapObject, ts)
      store.put(sapObject, buf)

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
