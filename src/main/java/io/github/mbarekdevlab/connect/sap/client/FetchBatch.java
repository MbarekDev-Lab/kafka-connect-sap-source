package io.github.mbarekdevlab.connect.sap.client;

import io.github.mbarekdevlab.connect.sap.domain.SapChangeEvent;
import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import java.util.List;

/**
 * Result of a single delta-fetch call against an SAP source.
 *
 * <p>Entries are ordered strictly ascending by {@link SapCursor} ({@code updatedAtEpochMs},
 * {@code docId}) so mixed valid records and poison records can advance the watermark safely.
 */
public record FetchBatch(List<Item> items) {

  public sealed interface Item {
    record Valid(SapChangeEvent event) implements Item {}

    record Poison(SapError.PoisonRecordError error) implements Item {}

    default SapCursor cursor() {
      return switch (this) {
        case Valid v -> v.event().cursor();
        case Poison p -> p.error().cursor();
      };
    }
  }

  public FetchBatch {
    items = List.copyOf(items);
  }
}
