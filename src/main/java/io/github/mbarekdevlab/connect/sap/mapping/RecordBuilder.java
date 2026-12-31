package io.github.mbarekdevlab.connect.sap.mapping;

import io.github.mbarekdevlab.connect.sap.domain.SapChangeEvent;
import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.source.SourceRecord;

/** Constructs Kafka Connect {@link SourceRecord} instances for both domain events and DLQ envelopes. */
public final class RecordBuilder {
  public static final String HEADER_SOURCE = "sap.source";
  public static final String HEADER_SAP_SYSTEM_ID = "sap.system.id";
  public static final String HEADER_SAP_OBJECT = "sap.object";
  public static final String HEADER_SAP_TABLE = "sap.table";
  public static final String HEADER_IDOC_TYPE = "sap.idoc.type";
  public static final String HEADER_IDOC_NUMBER = "sap.idoc.number";
  public static final String HEADER_OPERATION = "sap.operation";
  public static final String HEADER_ERROR_CODE = "error.code";
  public static final String HEADER_ERROR_MESSAGE = "error.message";
  public static final String HEADER_ERROR_STAGE = "error.stage";
  public static final String HEADER_CONNECTOR_NAME = "connector.name";

  /** Helper schema accessors kept explicit for converters/tests. */
  public static final Schema KEY_SCHEMA = SapChangeEvent.KEY_SCHEMA;
  public static final Schema VALUE_SCHEMA = SapChangeEvent.VALUE_SCHEMA;
  public static final Schema DLQ_VALUE_SCHEMA = SapChangeEvent.DLQ_VALUE_SCHEMA;

  private RecordBuilder() {}

  public static SourceRecord buildDataRecord(
      SapChangeEvent event, String targetTopic, long extractedAtEpochMs) {
    return buildDataRecord(event, targetTopic, extractedAtEpochMs, "sap-source");
  }

  public static SourceRecord buildDataRecord(
      SapChangeEvent event, String targetTopic, long extractedAtEpochMs, String connectorName) {
    Map<String, Object> partition =
        SapCursor.sourcePartition(event.sapSystemId(), event.sapClientNumber(), event.sapObject());
    Map<String, Object> offset = event.cursor().toOffsetMap();
    Headers headers =
        new ConnectHeaders()
            .addString(HEADER_SOURCE, "sap-source-connector")
            .addString(HEADER_CONNECTOR_NAME, connectorName)
            .addString(HEADER_SAP_SYSTEM_ID, event.sapSystemId())
            .addString(HEADER_SAP_OBJECT, event.sapObject().code())
            .addString(HEADER_SAP_TABLE, event.sapObject().sapTable())
            .addString(HEADER_IDOC_TYPE, event.sapObject().idocType())
            .addString(HEADER_IDOC_NUMBER, event.idocNumber())
            .addString(HEADER_OPERATION, event.operation().code());

    return new SourceRecord(
        partition,
        offset,
        targetTopic,
        null,
        SapChangeEvent.KEY_SCHEMA,
        event.toKeyStruct(),
        SapChangeEvent.VALUE_SCHEMA,
        event.toValueStruct(extractedAtEpochMs),
        event.updatedAtEpochMs(),
        headers);
  }

  /**
   * Emits a structured dead-letter record while carrying the poison record's cursor as offset
   * so the stream can progress without stalling or losing diagnostic context.
   */
  public static SourceRecord buildDlqRecord(
      SapError.PoisonRecordError error,
      String sapSystemId,
      String sapClientNumber,
      String dlqTopic,
      String connectorName,
      long failedAtEpochMs) {
    Map<String, Object> partition =
        SapCursor.sourcePartition(sapSystemId, sapClientNumber, error.sapObject());
    Map<String, Object> offset = error.cursor().toOffsetMap();
    Struct key =
        new Struct(SapChangeEvent.KEY_SCHEMA)
            .put("sap_system_id", sapSystemId)
            .put("sap_object", error.sapObject().code())
            .put("doc_id", error.docId());
    Struct value =
        new Struct(SapChangeEvent.DLQ_VALUE_SCHEMA)
            .put("sap_system_id", sapSystemId)
            .put("sap_client", sapClientNumber)
            .put("sap_object", error.sapObject().code())
            .put("doc_id", error.docId())
            .put("updated_at_epoch_ms", error.cursor().updatedAtEpochMs())
            .put("error_code", error.errorCode())
            .put("error_message", error.message())
            .put("raw_payload", error.rawPayload())
            .put("failed_at_epoch_ms", failedAtEpochMs);

    Headers headers =
        new ConnectHeaders()
            .addString(HEADER_SOURCE, "sap-source-connector")
            .addString(HEADER_CONNECTOR_NAME, connectorName)
            .addString(HEADER_SAP_SYSTEM_ID, sapSystemId)
            .addString(HEADER_SAP_OBJECT, error.sapObject().code())
            .addString(HEADER_ERROR_CODE, error.errorCode())
            .addString(HEADER_ERROR_MESSAGE, error.message())
            .addString(HEADER_ERROR_STAGE, "extract");

    return new SourceRecord(
        partition,
        offset,
        dlqTopic,
        null,
        SapChangeEvent.KEY_SCHEMA,
        key,
        SapChangeEvent.DLQ_VALUE_SCHEMA,
        value,
        failedAtEpochMs,
        headers);
  }
}
