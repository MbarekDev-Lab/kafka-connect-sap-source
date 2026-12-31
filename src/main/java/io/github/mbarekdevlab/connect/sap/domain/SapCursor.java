package io.github.mbarekdevlab.connect.sap.domain;

import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Composite watermark cursor for deterministic, duplicate-free delta polling.
 *
 * <p>SAP change documents ({@code CDHDR} / {@code VBAK.ERDAT+ERZET} / OData {@code $filter})
 * frequently share the same millisecond or second timestamp under batch postings. Combining
 * {@code updatedAtEpochMs} with the monotonically comparable {@code docId} guarantees a strict
 * total order and prevents silently skipping records sharing a boundary timestamp.
 */
public record SapCursor(long updatedAtEpochMs, String docId) implements Comparable<SapCursor> {

  public static final String UPDATED_AT_KEY = "updated_at_epoch_ms";
  public static final String DOC_ID_KEY = "doc_id";

  /** Epoch origin used when no committed offset exists in Kafka Connect's offset store. */
  public static final SapCursor INITIAL = new SapCursor(0L, "");

  public static final Comparator<SapCursor> ORDERING =
      Comparator.comparingLong(SapCursor::updatedAtEpochMs).thenComparing(SapCursor::docId);

  /** Result of decoding a persisted Kafka Connect offset map. */
  public sealed interface DecodeResult {
    record Loaded(SapCursor cursor) implements DecodeResult {}

    record Empty() implements DecodeResult {}

    record Corrupted(String reason) implements DecodeResult {}
  }

  public Map<String, Object> toOffsetMap() {
    LinkedHashMap<String, Object> map = new LinkedHashMap<>(2);
    // Deterministic alphabetical insertion order (avoid Map.of per-JVM randomized iteration order)
    map.put(DOC_ID_KEY, docId);
    map.put(UPDATED_AT_KEY, updatedAtEpochMs);
    return Collections.unmodifiableMap(map);
  }

  public boolean isAfter(SapCursor other) {
    return ORDERING.compare(this, other) > 0;
  }

  @Override
  public int compareTo(SapCursor other) {
    return ORDERING.compare(this, other);
  }

  /**
   * Decodes a persisted Connect offset map back into a {@link SapCursor}.
   *
   * <p>Returns {@link DecodeResult.Empty} when no offset has been committed yet (cold start),
   * and {@link DecodeResult.Corrupted} when the stored map is corrupted or has unexpected types.
   */
  public static DecodeResult fromOffsetMap(Map<String, ?> raw) {
    if (raw == null || raw.isEmpty()) {
      return new DecodeResult.Empty();
    }

    Object rawTs = raw.get(UPDATED_AT_KEY);
    long ts;
    if (rawTs == null) {
      return new DecodeResult.Corrupted("Missing offset field '" + UPDATED_AT_KEY + "'");
    } else if (rawTs instanceof Number n) {
      ts = n.longValue();
    } else if (rawTs instanceof String s) {
      try {
        ts = Long.parseLong(s);
      } catch (NumberFormatException e) {
        return new DecodeResult.Corrupted("Invalid '" + UPDATED_AT_KEY + "': " + e.getMessage());
      }
    } else {
      return new DecodeResult.Corrupted(
          "Unexpected type for '" + UPDATED_AT_KEY + "': " + rawTs.getClass().getName());
    }

    if (ts < 0L) {
      return new DecodeResult.Corrupted("'" + UPDATED_AT_KEY + "' must be >= 0, got " + ts);
    }

    Object rawId = raw.get(DOC_ID_KEY);
    String id;
    if (rawId == null) {
      return new DecodeResult.Corrupted("Missing offset field '" + DOC_ID_KEY + "'");
    } else if (rawId instanceof String s) {
      id = s;
    } else {
      return new DecodeResult.Corrupted(
          "Unexpected type for '" + DOC_ID_KEY + "': " + rawId.getClass().getName());
    }

    return new DecodeResult.Loaded(new SapCursor(ts, id));
  }

  /**
   * Builds the Kafka Connect source partition map identifying a single logical stream.
   *
   * <p>Uses a {@link LinkedHashMap} with sorted keys instead of {@code Map.of(...)} because Java's
   * immutable {@code Map.of} randomizes iteration order per JVM restart ({@code SALT32L}).
   * Kafka Connect's {@code JsonConverter} serializes {@code _connect-offsets} keys in map iteration
   * order, so unstable key ordering causes silent offset loss and full reloads on restart.
   */
  public static Map<String, Object> sourcePartition(
      String sapSystemId, String sapClientNumber, SapObject sapObject) {
    LinkedHashMap<String, Object> map = new LinkedHashMap<>(3);
    map.put("sap_client", sapClientNumber);
    map.put("sap_object", sapObject.code());
    map.put("sap_system_id", sapSystemId);
    return Collections.unmodifiableMap(map);
  }
}
