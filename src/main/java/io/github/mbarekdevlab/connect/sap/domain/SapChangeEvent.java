package io.github.mbarekdevlab.connect.sap.domain;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

/** Normalized SAP change event emitted by a {@link io.github.mbarekdevlab.connect.sap.client.SapClient}. */
public record SapChangeEvent(
    String sapSystemId,
    String sapClientNumber,
    SapObject sapObject,
    String docId,
    String idocNumber,
    OperationType operation,
    long updatedAtEpochMs,
    String payloadJson) {

  public static final Schema KEY_SCHEMA =
      SchemaBuilder.struct()
          .name("io.github.mbarekdevlab.connect.sap.SapChangeKey")
          .version(1)
          .field("sap_system_id", Schema.STRING_SCHEMA)
          .field("sap_object", Schema.STRING_SCHEMA)
          .field("doc_id", Schema.STRING_SCHEMA)
          .build();

  public static final Schema VALUE_SCHEMA =
      SchemaBuilder.struct()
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
          .build();

  public static final Schema DLQ_VALUE_SCHEMA =
      SchemaBuilder.struct()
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
          .build();

  public SapCursor cursor() {
    return new SapCursor(updatedAtEpochMs, docId);
  }

  public Struct toKeyStruct() {
    return new Struct(KEY_SCHEMA)
        .put("sap_system_id", sapSystemId)
        .put("sap_object", sapObject.code())
        .put("doc_id", docId);
  }

  public Struct toValueStruct(long extractedAtEpochMs) {
    return new Struct(VALUE_SCHEMA)
        .put("sap_system_id", sapSystemId)
        .put("sap_client", sapClientNumber)
        .put("sap_object", sapObject.code())
        .put("sap_table", sapObject.sapTable())
        .put("idoc_type", sapObject.idocType())
        .put("idoc_number", idocNumber)
        .put("doc_id", docId)
        .put("operation", operation.code())
        .put("updated_at_epoch_ms", updatedAtEpochMs)
        .put("extracted_at_epoch_ms", extractedAtEpochMs)
        .put("payload_json", payloadJson);
  }
}
