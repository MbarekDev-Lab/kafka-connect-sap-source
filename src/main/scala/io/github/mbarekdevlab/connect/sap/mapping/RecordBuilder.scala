package io.github.mbarekdevlab.connect.sap.mapping

import io.github.mbarekdevlab.connect.sap.domain.{SapChangeEvent, SapCursor, SapError}
import org.apache.kafka.connect.data.{Schema, Struct}
import org.apache.kafka.connect.header.ConnectHeaders
import org.apache.kafka.connect.source.SourceRecord

/** Constructs Kafka Connect [[SourceRecord]] instances for both domain events and DLQ envelopes. */
object RecordBuilder:
  val HeaderSource = "sap.source"
  val HeaderSapSystemId = "sap.system.id"
  val HeaderSapObject = "sap.object"
  val HeaderSapTable = "sap.table"
  val HeaderIdocType = "sap.idoc.type"
  val HeaderIdocNumber = "sap.idoc.number"
  val HeaderOperation = "sap.operation"
  val HeaderErrorCode = "error.code"
  val HeaderErrorMessage = "error.message"
  val HeaderErrorStage = "error.stage"
  val HeaderConnectorName = "connector.name"

  def buildDataRecord(
      event: SapChangeEvent,
      targetTopic: String,
      extractedAtEpochMs: Long,
      connectorName: String = "sap-source"
  ): SourceRecord =
    val partition = SapCursor.sourcePartition(event.sapSystemId, event.sapClientNumber, event.sapObject)
    val offset = event.cursor.toOffsetMap
    val headers = new ConnectHeaders()
      .addString(HeaderSource, "sap-source-connector")
      .addString(HeaderConnectorName, connectorName)
      .addString(HeaderSapSystemId, event.sapSystemId)
      .addString(HeaderSapObject, event.sapObject.code)
      .addString(HeaderSapTable, event.sapObject.sapTable)
      .addString(HeaderIdocType, event.sapObject.idocType)
      .addString(HeaderIdocNumber, event.idocNumber)
      .addString(HeaderOperation, event.operation.code)

    new SourceRecord(
      partition,
      offset,
      targetTopic,
      null,
      SapChangeEvent.KeySchema,
      event.toKeyStruct,
      SapChangeEvent.ValueSchema,
      event.toValueStruct(extractedAtEpochMs),
      event.updatedAtEpochMs,
      headers
    )

  /** Emits a structured dead-letter record while carrying the poison record's cursor as offset
    * so the stream can progress without stalling or losing diagnostic context.
    */
  def buildDlqRecord(
      error: SapError.PoisonRecordError,
      sapSystemId: String,
      sapClientNumber: String,
      dlqTopic: String,
      connectorName: String,
      failedAtEpochMs: Long
  ): SourceRecord =
    val partition = SapCursor.sourcePartition(sapSystemId, sapClientNumber, error.sapObject)
    val offset = error.cursor.toOffsetMap
    val key = new Struct(SapChangeEvent.KeySchema)
      .put("sap_system_id", sapSystemId)
      .put("sap_object", error.sapObject.code)
      .put("doc_id", error.docId)
    val value = new Struct(SapChangeEvent.DlqValueSchema)
      .put("sap_system_id", sapSystemId)
      .put("sap_client", sapClientNumber)
      .put("sap_object", error.sapObject.code)
      .put("doc_id", error.docId)
      .put("updated_at_epoch_ms", error.cursor.updatedAtEpochMs)
      .put("error_code", error.errorCode)
      .put("error_message", error.message)
      .put("raw_payload", error.rawPayload)
      .put("failed_at_epoch_ms", failedAtEpochMs)

    val headers = new ConnectHeaders()
      .addString(HeaderSource, "sap-source-connector")
      .addString(HeaderConnectorName, connectorName)
      .addString(HeaderSapSystemId, sapSystemId)
      .addString(HeaderSapObject, error.sapObject.code)
      .addString(HeaderErrorCode, error.errorCode)
      .addString(HeaderErrorMessage, error.message)
      .addString(HeaderErrorStage, "extract")

    new SourceRecord(
      partition,
      offset,
      dlqTopic,
      null,
      SapChangeEvent.KeySchema,
      key,
      SapChangeEvent.DlqValueSchema,
      value,
      failedAtEpochMs,
      headers
    )

  /** Helper schema accessor kept explicit for converters/tests. */
  val keySchema: Schema = SapChangeEvent.KeySchema
  val valueSchema: Schema = SapChangeEvent.ValueSchema
  val dlqValueSchema: Schema = SapChangeEvent.DlqValueSchema
