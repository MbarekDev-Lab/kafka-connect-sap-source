package io.github.mbarekdevlab.connect.sap.client

import io.github.mbarekdevlab.connect.sap.domain.{SapChangeEvent, SapCursor, SapError, SapObject}

/** Result of a single delta-fetch call against an SAP source.
  *
  * Entries are ordered strictly ascending by [[SapCursor]] (`updatedAtEpochMs`, `docId`)
  * so mixed valid records and poison records can advance the watermark safely.
  */
final case class FetchBatch(
    items: Vector[Either[SapError.PoisonRecordError, SapChangeEvent]]
)

/** Port abstraction separating Kafka Connect lifecycle from the SAP transport.
  *
  * Production adapters implement this trait for:
  * - SAP JCo / RFC (`CDHDR` / `CDPOS` / custom delta function modules)
  * - SAP IDoc listener / staging queue
  * - SAP OData delta-token services (S/4HANA Cloud)
  */
trait SapClient extends AutoCloseable:
  def fetchChanges(
      sapObject: SapObject,
      afterCursor: SapCursor,
      maxBatchSize: Int
  ): Either[SapError, FetchBatch]

  override def close(): Unit = ()
