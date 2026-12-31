package io.github.mbarekdevlab.connect.sap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

public final class SapCursorTest {

  @Provide
  Arbitrary<SapCursor> cursors() {
    Arbitrary<Long> timestamps = Arbitraries.longs().between(0L, Long.MAX_VALUE / 2);
    Arbitrary<String> ids = Arbitraries.strings().alpha().numeric().ofMaxLength(20).map(s -> "DOC-" + s);
    return Combinators.combine(timestamps, ids).as(SapCursor::new);
  }

  @Property
  void roundTripSerializationThroughConnectOffsetMapPreservesCursor(@ForAll("cursors") SapCursor cursor) {
    SapCursor.DecodeResult decoded = SapCursor.fromOffsetMap(cursor.toOffsetMap());
    assertEquals(new SapCursor.DecodeResult.Loaded(cursor), decoded);
  }

  @Property
  void compositeCursorOrderingIsStrictlyTotalAndBreaksTimestampTiesByDocId(
      @ForAll("cursors") SapCursor a, @ForAll("cursors") SapCursor b) {
    assertEquals(
        Integer.signum(SapCursor.ORDERING.compare(a, b)),
        -Integer.signum(SapCursor.ORDERING.compare(b, a)));

    if (a.updatedAtEpochMs() == b.updatedAtEpochMs()) {
      assertEquals(
          Integer.signum(SapCursor.ORDERING.compare(a, b)),
          Integer.signum(a.docId().compareTo(b.docId())));
    } else {
      assertEquals(
          Integer.signum(SapCursor.ORDERING.compare(a, b)),
          Integer.signum(Long.compare(a.updatedAtEpochMs(), b.updatedAtEpochMs())));
    }
  }

  @Test
  void fromOffsetMapReturnsEmptyOnNullOrEmptyOffsetMap() {
    assertInstanceOf(SapCursor.DecodeResult.Empty.class, SapCursor.fromOffsetMap(null));
    assertInstanceOf(
        SapCursor.DecodeResult.Empty.class, SapCursor.fromOffsetMap(new HashMap<String, Object>()));
  }

  @Test
  void fromOffsetMapParsesNumericStringsDefensively() {
    Map<String, Object> raw =
        Map.of(SapCursor.UPDATED_AT_KEY, "1735689600000", SapCursor.DOC_ID_KEY, "VBAK-00000007");
    assertEquals(
        new SapCursor.DecodeResult.Loaded(new SapCursor(1735689600000L, "VBAK-00000007")),
        SapCursor.fromOffsetMap(raw));
  }

  @Test
  void fromOffsetMapRejectsNegativeTimestampsMissingFieldsAndWrongTypes() {
    Map<String, Object> negative =
        Map.of(SapCursor.UPDATED_AT_KEY, -1L, SapCursor.DOC_ID_KEY, "VBAK-1");
    assertInstanceOf(SapCursor.DecodeResult.Corrupted.class, SapCursor.fromOffsetMap(negative));

    Map<String, Object> missingDocId = Map.of(SapCursor.UPDATED_AT_KEY, 10L);
    assertInstanceOf(SapCursor.DecodeResult.Corrupted.class, SapCursor.fromOffsetMap(missingDocId));

    Map<String, Object> badType =
        Map.of(SapCursor.UPDATED_AT_KEY, Boolean.TRUE, SapCursor.DOC_ID_KEY, "VBAK-1");
    assertInstanceOf(SapCursor.DecodeResult.Corrupted.class, SapCursor.fromOffsetMap(badType));
  }

  @Test
  void sourcePartitionUniquelyScopesSidClientAndLogicalSapObject() {
    Map<String, Object> p1 = SapCursor.sourcePartition("PRD", "100", SapObject.SALES_ORDER);
    Map<String, Object> p2 = SapCursor.sourcePartition("PRD", "200", SapObject.SALES_ORDER);
    Map<String, Object> p3 = SapCursor.sourcePartition("PRD", "100", SapObject.MATERIAL);
    assertNotEquals(p1, p2);
    assertNotEquals(p1, p3);
    assertEquals("SALES_ORDER", p1.get("sap_object"));
  }

  @Test
  void sourcePartitionAndToOffsetMapPreserveDeterministicSortedKeyOrderAcrossJvmRestarts() {
    List<String> partitionKeys =
        new ArrayList<>(SapCursor.sourcePartition("DEV", "100", SapObject.SALES_ORDER).keySet());
    assertEquals(List.of("sap_client", "sap_object", "sap_system_id"), partitionKeys);

    List<String> offsetKeys =
        new ArrayList<>(new SapCursor(1735689600000L, "VBAK-00000001").toOffsetMap().keySet());
    assertEquals(List.of(SapCursor.DOC_ID_KEY, SapCursor.UPDATED_AT_KEY), offsetKeys);
  }
}
