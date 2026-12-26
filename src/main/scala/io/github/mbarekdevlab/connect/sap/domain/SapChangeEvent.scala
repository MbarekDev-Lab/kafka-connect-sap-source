package io.github.mbarekdevlab.connect.sap.domain

import org.apache.kafka.connect.data.{Schema, SchemaBuilder, Struct}

enum OperationType(val code: String):
  case Create extends OperationType("C")
  case Update extends OperationType("U")
  case Delete extends OperationType("D")

/** Normalized SAP change event emitted by a [[io.github.mbarekdevlab.connect.sap.client.SapClient]]. */
final case class SapChangeEvent(
    sapSystemId: String,
    sapClientNumber: String,
    sapObject: SapObject,
    docId: String,
    idocNumber: String,
    operation: OperationType,
    updatedAtEpochMs: Long,
    payloadJson: String
):
  def cursor: SapCursor = SapCursor(updatedAtEpochMs, docId)

  def toKeyStruct: Struct =
    new Struct(SapChangeEvent.KeySchema)
      .put("sap_system_id", sapSystemId)
      .put("sap_object", sapObject.code)
      .put("doc_id", docId)

  def toValueStruct(extractedAtEpochMs: Long): Struct =
    new Struct(SapChangeEvent.ValueSchema)
      .put("sap_system_id", sapSystemId)
      .put("sap_client", sapClientNumber)
      .put("sap_object", sapObject.code)
      .put("sap_table", sapObject.sapTable)
      .put("idoc_type", sapObject.idocType)
      .put("idoc_number", idocNumber)
      .put("doc_id", docId)
      .put("operation", operation.code)
      .put("updated_at_epoch_ms", updatedAtEpochMs)
      .put("extracted_at_epoch_ms", extractedAtEpochMs)
      .put("payload_json", payloadJson)

object SapChangeEvent:
  val KeySchema: Schema = SchemaBuilder.struct()
    .name("io.github.mbarekdevlab.connect.sap.SapChangeKey")
    .version(1)
    .field("sap_system_id", Schema.STRING_SCHEMA)
    .field("sap_object", Schema.STRING_SCHEMA)
    .field("doc_id", Schema.STRING_SCHEMA)
    .build()

  val ValueSchema: Schema = SchemaBuilder.struct()
    .name("io.github.mbarekdevlab.connect.sap.SapChangeValue")
    .version(1)
    .field("sap_system_id", Schema.STRING_SCHEMA)
    .field("sap_client", Schema.STRING_SCHEMA)
    .field("sap_object", Schema.STRING_SCHEMA)
    .field("sap_table", Schema.STRING_SCHEMA)
    .field("idoc_type", Schema.STRING_SCHEMA)
    .field("idoc_number", Schema.STRING_SCHEMA)
    .field("doc_id", Schema.STRING_SCHEMA)
    .field("operation", Schema.STRING_SCHEMA)
    .field("updated_at_epoch_ms", Schema.INT64_SCHEMA)
    .field("extracted_at_epoch_ms", Schema.INT64_SCHEMA)
    .field("payload_json", Schema.STRING_SCHEMA)
    .build()

  val DlqValueSchema: Schema = SchemaBuilder.struct()
    .name("io.github.mbarekdevlab.connect.sap.SapDlqValue")
    .version(1)
    .field("sap_system_id", Schema.STRING_SCHEMA)
    .field("sap_client", Schema.STRING_SCHEMA)
    .field("sap_object", Schema.STRING_SCHEMA)
    .field("doc_id", Schema.STRING_SCHEMA)
    .field("updated_at_epoch_ms", Schema.INT64_SCHEMA)
    .field("error_code", Schema.STRING_SCHEMA)
    .field("error_message", Schema.STRING_SCHEMA)
    .field("raw_payload", Schema.STRING_SCHEMA)
    .field("failed_at_epoch_ms", Schema.INT64_SCHEMA)
    .build()
