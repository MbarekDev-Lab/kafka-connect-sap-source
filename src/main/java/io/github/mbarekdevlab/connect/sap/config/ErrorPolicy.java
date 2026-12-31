package io.github.mbarekdevlab.connect.sap.config;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Handling policy for non-retryable poison records encountered inside a {@code SourceTask}.
 *
 * <p>Note: Kafka Connect's {@code ErrantRecordReporter} API exists only on {@code SinkTaskContext}.
 * Source connectors must therefore handle record-level deserialization/validation
 * failures explicitly (see ADR-0002).
 */
public enum ErrorPolicy {
  FAIL("fail"),
  SKIP("skip"),
  DLQ("dlq");

  private final String value;

  public static final List<String> ALL_VALUES =
      Arrays.stream(values()).map(ErrorPolicy::value).toList();

  ErrorPolicy(String value) {
    this.value = value;
  }

  public String value() {
    return value;
  }

  public static Optional<ErrorPolicy> findByValue(String raw) {
    String normalized = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
    return Arrays.stream(values()).filter(p -> p.value.equals(normalized)).findFirst();
  }

  public static ErrorPolicy fromStringOrThrow(String raw) {
    return findByValue(raw)
        .orElseThrow(
            () -> {
              String allowed =
                  Arrays.stream(values()).map(ErrorPolicy::value).collect(Collectors.joining(", "));
              return new IllegalArgumentException(
                  "Invalid error policy '" + raw + "'. Allowed values: " + allowed);
            });
  }
}
