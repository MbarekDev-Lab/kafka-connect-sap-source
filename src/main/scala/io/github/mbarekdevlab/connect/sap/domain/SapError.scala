package io.github.mbarekdevlab.connect.sap.domain

/** Classified error hierarchy separating retryable, poison-record, and fatal conditions.
  *
  * Mirrors Kafka Connect operational semantics:
  * - [[TransientSapError]] -> throw `RetriableException` with exponential backoff, never advance offset.
  * - [[PoisonRecordError]] -> apply configured `ErrorPolicy` (`fail` | `skip` | `dlq`) per record.
  * - [[FatalSapError]]     -> throw `ConnectException` to transition task to `FAILED` for operator intervention.
  */
sealed trait SapError:
  def message: String
  def cause: Option[Throwable]

object SapError:
  final case class TransientSapError(
      message: String,
      errorCode: String = "RFC_TRANSIENT",
      cause: Option[Throwable] = None
  ) extends SapError

  final case class PoisonRecordError(
      sapObject: SapObject,
      docId: String,
      cursor: SapCursor,
      rawPayload: String,
      message: String,
      errorCode: String = "PAYLOAD_INVALID",
      cause: Option[Throwable] = None
  ) extends SapError

  final case class FatalSapError(
      message: String,
      errorCode: String = "SAP_FATAL",
      cause: Option[Throwable] = None
  ) extends SapError
