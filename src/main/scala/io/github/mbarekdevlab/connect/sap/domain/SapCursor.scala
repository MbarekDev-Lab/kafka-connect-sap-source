package io.github.mbarekdevlab.connect.sap.domain

import java.util.{Collections, LinkedHashMap, Map => JMap}
import scala.util.Try

/** Composite watermark cursor for deterministic, duplicate-free delta polling.
  *
  * SAP change documents (`CDHDR` / `VBAK.ERDAT+ERZET` / OData `$filter`) frequently
  * share the same millisecond or second timestamp under batch postings. Combining
  * `updatedAtEpochMs` with the monotonically comparable `docId` guarantees a strict
  * total order and prevents silently skipping records sharing a boundary timestamp.
  */
final case class SapCursor(updatedAtEpochMs: Long, docId: String):
  def toOffsetMap: JMap[String, Object] =
    val map = new LinkedHashMap[String, Object](2)
    // Deterministic alphabetical insertion order (avoid Map.of per-JVM randomized iteration order)
    map.put(SapCursor.DocIdKey, docId)
    map.put(SapCursor.UpdatedAtKey, Long.box(updatedAtEpochMs))
    Collections.unmodifiableMap(map)

  def isAfter(other: SapCursor): Boolean =
    SapCursor.given_Ordering_SapCursor.gt(this, other)

object SapCursor:
  val UpdatedAtKey = "updated_at_epoch_ms"
  val DocIdKey = "doc_id"

  /** Epoch origin used when no committed offset exists in Kafka Connect's offset store. */
  val Initial: SapCursor = SapCursor(0L, "")

  given Ordering[SapCursor] =
    Ordering.by(c => (c.updatedAtEpochMs, c.docId))

  /** Decodes a persisted Connect offset map back into a [[SapCursor]].
    *
    * Returns `Right(None)` when no offset has been committed yet (cold start),
    * and `Left(reason)` when the stored map is corrupted or has unexpected types.
    */
  def fromOffsetMap(raw: JMap[String, ?]): Either[String, Option[SapCursor]] =
    if raw == null || raw.isEmpty then Right(None)
    else
      val tsOpt = Option(raw.get(UpdatedAtKey)).toRight(s"Missing offset field '$UpdatedAtKey'")
        .flatMap {
          case n: java.lang.Number => Right(n.longValue())
          case s: String           => Try(s.toLong).toEither.left.map(e => s"Invalid '$UpdatedAtKey': ${e.getMessage}")
          case other               => Left(s"Unexpected type for '$UpdatedAtKey': ${other.getClass.getName}")
        }
        .flatMap { ts =>
          if ts < 0L then Left(s"'$UpdatedAtKey' must be >= 0, got $ts") else Right(ts)
        }

      val idOpt = Option(raw.get(DocIdKey)).toRight(s"Missing offset field '$DocIdKey'")
        .flatMap {
          case s: String => Right(s)
          case other     => Left(s"Unexpected type for '$DocIdKey': ${other.getClass.getName}")
        }

      for
        ts <- tsOpt
        id <- idOpt
      yield Some(SapCursor(ts, id))

  /** Builds the Kafka Connect source partition map identifying a single logical stream.
    *
    * Uses a `LinkedHashMap` with sorted keys instead of `Map.of(...)` because Java's
    * immutable `Map.of` randomizes iteration order per JVM restart (`SALT32L`).
    * Kafka Connect's `JsonConverter` serializes `_connect-offsets` keys in map iteration
    * order, so unstable key ordering causes silent offset loss and full reloads on restart.
    */
  def sourcePartition(sapSystemId: String, sapClientNumber: String, sapObject: SapObject): JMap[String, Object] =
    val map = new LinkedHashMap[String, Object](3)
    map.put("sap_client", sapClientNumber)
    map.put("sap_object", sapObject.code)
    map.put("sap_system_id", sapSystemId)
    Collections.unmodifiableMap(map)
