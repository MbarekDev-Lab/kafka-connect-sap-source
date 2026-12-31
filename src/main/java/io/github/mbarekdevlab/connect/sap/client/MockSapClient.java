package io.github.mbarekdevlab.connect.sap.client;

import io.github.mbarekdevlab.connect.sap.domain.OperationType;
import io.github.mbarekdevlab.connect.sap.domain.SapChangeEvent;
import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * Simulated SAP RFC/IDoc delta extractor for local development, demos, and automated tests.
 *
 * <p>Features:
 * <ul>
 *   <li>Seeds historical change documents deterministically on first poll (including intentional
 *       same-timestamp ties to exercise composite watermark ordering).
 *   <li>Rate-limits synthetic live deltas via {@code liveEventIntervalMs} so
 *       {@code SapSourceTask.poll()} sleeps {@code poll.interval.ms} instead of spinning in a tight loop.
 *   <li>Bounds per-object in-memory retention to prevent unbounded heap growth on long runs.
 *   <li>Seeds per-object sequence counters from any resumed {@code afterCursor} to avoid docId reuse.
 *   <li>Supports configurable transient RFC failure and poison-record injection.
 * </ul>
 */
public final class MockSapClient implements SapClient {
  private static final long BASE_EPOCH_MS = 1735689600000L; // 2025-01-01T00:00:00Z

  private final String sapSystemId;
  private final String sapClientNumber;
  private final int seedRecordsPerObject;
  private final int poisonEveryN;
  private final int transientFailureEveryN;
  private final long liveEventIntervalMs;
  private final int maxRetainedRecordsPerObject;
  private final LongSupplier clockMs;

  private final AtomicInteger fetchCounter = new AtomicInteger(0);
  private final AtomicInteger globalEventSeq = new AtomicInteger(0);
  private final ConcurrentHashMap<SapObject, AtomicInteger> perObjectSeq = new ConcurrentHashMap<>();
  private final Set<SapObject> seededObjects = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<SapObject, Long> lastLiveEventMs = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<SapObject, List<FetchBatch.Item>> store = new ConcurrentHashMap<>();

  public MockSapClient(String sapSystemId, String sapClientNumber) {
    this(sapSystemId, sapClientNumber, 5, 0, 0, 1000L, 1000, () -> Instant.now().toEpochMilli());
  }

  public MockSapClient(
      String sapSystemId,
      String sapClientNumber,
      int seedRecordsPerObject,
      int poisonEveryN,
      int transientFailureEveryN,
      long liveEventIntervalMs) {
    this(
        sapSystemId,
        sapClientNumber,
        seedRecordsPerObject,
        poisonEveryN,
        transientFailureEveryN,
        liveEventIntervalMs,
        1000,
        () -> Instant.now().toEpochMilli());
  }

  public MockSapClient(
      String sapSystemId,
      String sapClientNumber,
      int seedRecordsPerObject,
      int poisonEveryN,
      int transientFailureEveryN,
      long liveEventIntervalMs,
      int maxRetainedRecordsPerObject,
      LongSupplier clockMs) {
    this.sapSystemId = sapSystemId;
    this.sapClientNumber = sapClientNumber;
    this.seedRecordsPerObject = seedRecordsPerObject;
    this.poisonEveryN = poisonEveryN;
    this.transientFailureEveryN = transientFailureEveryN;
    this.liveEventIntervalMs = liveEventIntervalMs;
    this.maxRetainedRecordsPerObject = maxRetainedRecordsPerObject;
    this.clockMs = clockMs;
  }

  @Override
  public FetchResult fetchChanges(SapObject sapObject, SapCursor afterCursor, int maxBatchSize) {
    int attempt = fetchCounter.incrementAndGet();
    if (transientFailureEveryN > 0 && attempt % transientFailureEveryN == 0) {
      return new FetchResult.Failure(
          new SapError.TransientSapError(
              "Simulated RFC_COMMUNICATION_FAILURE calling Z_DELTA_EXTRACT for "
                  + sapObject.code()
                  + " (attempt #"
                  + attempt
                  + ")",
              "RFC_COMMUNICATION_FAILURE"));
    }

    ensureSeeded(sapObject, afterCursor);

    List<FetchBatch.Item> buffer = store.get(sapObject);
    List<FetchBatch.Item> delta;
    synchronized (buffer) {
      // Evict records already strictly at/below the committed cursor once buffer exceeds cap.
      if (buffer.size() > maxRetainedRecordsPerObject) {
        List<FetchBatch.Item> retained =
            buffer.stream().filter(entry -> entry.cursor().isAfter(afterCursor)).toList();
        buffer.clear();
        int fromIndex = Math.max(0, retained.size() - maxRetainedRecordsPerObject);
        buffer.addAll(retained.subList(fromIndex, retained.size()));
      }

      List<FetchBatch.Item> matching =
          buffer.stream()
              .filter(entry -> entry.cursor().isAfter(afterCursor))
              .sorted(Comparator.comparing(FetchBatch.Item::cursor))
              .limit(maxBatchSize)
              .toList();

      if (!matching.isEmpty()) {
        delta = matching;
      } else if (maxBatchSize > 0) {
        long now = clockMs.getAsLong();
        long prev = lastLiveEventMs.getOrDefault(sapObject, Long.MIN_VALUE);
        boolean intervalElapsed =
            liveEventIntervalMs <= 0L || prev == Long.MIN_VALUE || (now - prev) >= liveEventIntervalMs;

        if (intervalElapsed) {
          syncSequenceWithCursor(sapObject, afterCursor);
          FetchBatch.Item generated =
              nextEvent(sapObject, Math.max(now, afterCursor.updatedAtEpochMs()));
          lastLiveEventMs.put(sapObject, now);
          buffer.add(generated);
          if (buffer.size() > maxRetainedRecordsPerObject) {
            buffer.subList(0, buffer.size() - maxRetainedRecordsPerObject).clear();
          }

          delta = generated.cursor().isAfter(afterCursor) ? List.of(generated) : List.of();
        } else {
          // Return empty batch so SapSourceTask sleeps `poll.interval.ms`.
          delta = List.of();
        }
      } else {
        delta = List.of();
      }
    }

    return new FetchResult.Success(new FetchBatch(delta));
  }

  private void ensureSeeded(SapObject sapObject, SapCursor afterCursor) {
    if (seededObjects.add(sapObject)) {
      syncSequenceWithCursor(sapObject, afterCursor);
      List<FetchBatch.Item> buf = new ArrayList<>();
      // Skip seeding stale historical records when resuming past them.
      if (afterCursor.equals(SapCursor.INITIAL)) {
        for (int i = 0; i < seedRecordsPerObject; i++) {
          // Deliberately pair records on identical timestamps to verify composite (ts, docId) tie-breaking
          long ts = BASE_EPOCH_MS + ((i / 2) * 1000L);
          buf.add(nextEvent(sapObject, ts));
        }
      }
      store.put(sapObject, buf);
    }
  }

  private void syncSequenceWithCursor(SapObject sapObject, SapCursor cursor) {
    String prefix = sapObject.sapTable() + "-";
    if (cursor.docId().startsWith(prefix)) {
      String suffix = cursor.docId().substring(prefix.length());
      try {
        int parsedSeq = Integer.parseInt(suffix);
        AtomicInteger counter =
            perObjectSeq.computeIfAbsent(sapObject, ignored -> new AtomicInteger(0));
        counter.updateAndGet(current -> Math.max(current, parsedSeq));
      } catch (NumberFormatException ignored) {
        // Non-numeric docId suffix: leave sequence counter untouched
      }
    }
  }

  private FetchBatch.Item nextEvent(SapObject sapObject, long timestampMs) {
    AtomicInteger objCounter =
        perObjectSeq.computeIfAbsent(sapObject, ignored -> new AtomicInteger(0));
    int localSeq = objCounter.incrementAndGet();
    int globalSeq = globalEventSeq.incrementAndGet();
    String docId = String.format("%s-%08d", sapObject.sapTable(), localSeq);
    String idocNumber = String.format("%016d", 100000000L + globalSeq);
    SapCursor cursor = new SapCursor(timestampMs, docId);

    if (poisonEveryN > 0 && globalSeq % poisonEveryN == 0) {
      return new FetchBatch.Item.Poison(
          new SapError.PoisonRecordError(
              sapObject,
              docId,
              cursor,
              "{\"docId\":\"" + docId + "\",\"corrupt_amount\":\"NOT_A_NUMBER\",\"raw\":true}",
              "Malformed SAP IDoc segment for "
                  + sapObject.code()
                  + " docId="
                  + docId
                  + " (simulated poison record)",
              "IDOC_PARSE_ERROR"));
    }

    OperationType op;
    if (localSeq == 1) {
      op = OperationType.CREATE;
    } else if (localSeq % 7 == 0) {
      op = OperationType.DELETE;
    } else {
      op = OperationType.UPDATE;
    }

    String payload =
        switch (sapObject) {
          case SALES_ORDER ->
              "{\"VBELN\":\""
                  + docId
                  + "\",\"AUART\":\"OR\",\"KUNNR\":\"0000100"
                  + (localSeq % 10)
                  + "\",\"NETWR\":"
                  + (1000 + localSeq * 25)
                  + ",\"WAERK\":\"EUR\"}";
          case BUSINESS_PARTNER ->
              "{\"PARTNER\":\""
                  + docId
                  + "\",\"NAME_ORG1\":\"Customer GmbH #"
                  + localSeq
                  + "\",\"LAND1\":\"DE\",\"ORT01\":\"Stuttgart\"}";
          case MATERIAL ->
              "{\"MATNR\":\""
                  + docId
                  + "\",\"MTART\":\"FERT\",\"MEINS\":\"EA\",\"MAKTX\":\"Industrial Sensor #"
                  + localSeq
                  + "\"}";
        };

    return new FetchBatch.Item.Valid(
        new SapChangeEvent(
            sapSystemId, sapClientNumber, sapObject, docId, idocNumber, op, timestampMs, payload));
  }

  /** Package-private accessor for verifying bounded retention in unit tests. */
  public int retainedCountFor(SapObject sapObject) {
    List<FetchBatch.Item> buf = store.get(sapObject);
    if (buf == null) {
      return 0;
    }
    synchronized (buf) {
      return buf.size();
    }
  }
}
