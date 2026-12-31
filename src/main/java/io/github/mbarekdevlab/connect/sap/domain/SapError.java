package io.github.mbarekdevlab.connect.sap.domain;

import java.util.Optional;

/**
 * Classified error hierarchy separating retryable, poison-record, and fatal conditions.
 *
 * <p>Mirrors Kafka Connect operational semantics:
 * <ul>
 *   <li>{@link TransientSapError} -&gt; throw {@code RetriableException} with exponential backoff, never advance offset.
 *   <li>{@link PoisonRecordError} -&gt; apply configured {@code ErrorPolicy} ({@code fail} | {@code skip} | {@code dlq}) per record.
 *   <li>{@link FatalSapError} -&gt; throw {@code ConnectException} to transition task to {@code FAILED} for operator intervention.
 * </ul>
 */
public sealed interface SapError {
  String message();

  Optional<Throwable> cause();

  record TransientSapError(String message, String errorCode, Optional<Throwable> cause)
      implements SapError {
    public TransientSapError(String message, String errorCode) {
      this(message, errorCode, Optional.empty());
    }

    public TransientSapError(String message) {
      this(message, "RFC_TRANSIENT", Optional.empty());
    }
  }

  record PoisonRecordError(
      SapObject sapObject,
      String docId,
      SapCursor cursor,
      String rawPayload,
      String message,
      String errorCode,
      Optional<Throwable> cause)
      implements SapError {
    public PoisonRecordError(
        SapObject sapObject,
        String docId,
        SapCursor cursor,
        String rawPayload,
        String message,
        String errorCode) {
      this(sapObject, docId, cursor, rawPayload, message, errorCode, Optional.empty());
    }

    public PoisonRecordError(
        SapObject sapObject,
        String docId,
        SapCursor cursor,
        String rawPayload,
        String message) {
      this(sapObject, docId, cursor, rawPayload, message, "PAYLOAD_INVALID", Optional.empty());
    }
  }

  record FatalSapError(String message, String errorCode, Optional<Throwable> cause)
      implements SapError {
    public FatalSapError(String message, String errorCode) {
      this(message, errorCode, Optional.empty());
    }

    public FatalSapError(String message) {
      this(message, "SAP_FATAL", Optional.empty());
    }
  }
}
