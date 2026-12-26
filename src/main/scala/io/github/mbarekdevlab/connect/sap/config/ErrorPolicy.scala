package io.github.mbarekdevlab.connect.sap.config

/** Handling policy for non-retryable poison records encountered inside a `SourceTask`.
  *
  * Note: Kafka Connect's `ErrantRecordReporter` API exists only on `SinkTaskContext`.
  * Source connectors must therefore handle record-level deserialization/validation
  * failures explicitly (see ADR-0002).
  */
enum ErrorPolicy(val value: String):
  case Fail extends ErrorPolicy("fail")
  case Skip extends ErrorPolicy("skip")
  case Dlq extends ErrorPolicy("dlq")

object ErrorPolicy:
  def fromString(raw: String): Either[String, ErrorPolicy] =
    val normalized = Option(raw).map(_.trim.toLowerCase).getOrElse("")
    values.find(_.value == normalized).toRight(
      s"Invalid error policy '$raw'. Allowed values: ${values.map(_.value).mkString(", ")}"
    )

  val allValues: List[String] = values.map(_.value).toList
