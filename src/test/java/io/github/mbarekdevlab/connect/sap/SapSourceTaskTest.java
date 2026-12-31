package io.github.mbarekdevlab.connect.sap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.mbarekdevlab.connect.sap.client.FetchBatch;
import io.github.mbarekdevlab.connect.sap.client.MockSapClient;
import io.github.mbarekdevlab.connect.sap.client.SapClient;
import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import io.github.mbarekdevlab.connect.sap.domain.OperationType;
import io.github.mbarekdevlab.connect.sap.domain.SapChangeEvent;
import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import io.github.mbarekdevlab.connect.sap.mapping.RecordBuilder;
import java.lang.management.ManagementFactory;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.management.MBeanServer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;

public final class SapSourceTaskTest {

  private static SourceTaskContext stubContext(
      Map<Map<String, Object>, Map<String, ?>> storedOffsets) {
    OffsetStorageReader reader =
        new OffsetStorageReader() {
          @SuppressWarnings("unchecked")
          @Override
          public <T> Map<String, Object> offset(Map<String, T> partition) {
            return (Map<String, Object>) storedOffsets.get(partition);
          }

          @Override
          public <T> Map<Map<String, T>, Map<String, Object>> offsets(
              Collection<Map<String, T>> partitions) {
            Map<Map<String, T>, Map<String, Object>> out = new HashMap<>();
            for (Map<String, T> p : partitions) {
              out.put(p, offset(p));
            }
            return out;
          }
        };

    return new SourceTaskContext() {
      @Override
      public Map<String, String> configs() {
        return new HashMap<>();
      }

      @Override
      public OffsetStorageReader offsetStorageReader() {
        return reader;
      }

      @Override
      public PluginMetrics pluginMetrics() {
        return null;
      }
    };
  }

  private static HashMap<String, String> baseProps(Map<String, String> overrides) {
    HashMap<String, String> map = new HashMap<>();
    map.put(SapSourceConnector.CONNECTOR_NAME_CONFIG, "test-sap-source");
    map.put(SapSourceConnector.TASK_ID_CONFIG, "task-0");
    map.put(SapSourceConfig.SAP_SYSTEM_ID_CONFIG, "DEV");
    map.put(SapSourceConfig.SAP_CLIENT_CONFIG, "100");
    map.put(SapSourceConfig.SAP_OBJECTS_CONFIG, "SALES_ORDER");
    map.put(SapSourceConfig.TOPIC_PREFIX_CONFIG, "sap");
    map.put(SapSourceConfig.ERROR_POLICY_CONFIG, "dlq");
    map.put(SapSourceConfig.DLQ_TOPIC_CONFIG, "sap.dlq");
    map.put(SapSourceConfig.POLL_INTERVAL_MS_CONFIG, "50");
    map.put(SapSourceConfig.BATCH_SIZE_CONFIG, "10");
    map.put(SapSourceConfig.RETRY_BACKOFF_MS_CONFIG, "50");
    map.put(SapSourceConfig.RETRY_MAX_BACKOFF_MS_CONFIG, "200");
    map.put(SapSourceConfig.MAX_CONSECUTIVE_RETRIES_CONFIG, "2");
    map.putAll(overrides);
    return map;
  }

  private record ScriptedClient(SapClient client, List<SapCursor> seenCursors) {}

  private static ScriptedClient scriptedClient(List<SapClient.FetchResult> responses) {
    Deque<SapClient.FetchResult> queue = new ArrayDeque<>(responses);
    List<SapCursor> seenCursors = new ArrayList<>();
    SapClient client =
        (sapObject, afterCursor, maxBatchSize) -> {
          seenCursors.add(afterCursor);
          if (!queue.isEmpty()) {
            return queue.removeFirst();
          }
          return new SapClient.FetchResult.Success(new FetchBatch(List.of()));
        };
    return new ScriptedClient(client, seenCursors);
  }

  @Test
  void resumesCleanlyFromCommittedCompositeCursorAndHandlesSameTimestampTiesWithoutSkipping() {
    MockSapClient mock = new MockSapClient("DEV", "100", 5, 0, 0, 1000L, 1000, () -> 1735689610000L);
    SapSourceTask firstTask = new SapSourceTask(cfg -> mock, () -> 1735689605000L, ms -> {});
    firstTask.initialize(stubContext(Map.of()));
    firstTask.start(baseProps(Map.of(SapSourceConfig.BATCH_SIZE_CONFIG, "3")));

    List<SourceRecord> firstBatch = firstTask.poll();
    assertEquals(3, firstBatch.size());
    // Verify records 0 and 1 share the same timestamp yet have strictly increasing docIds
    SapCursor c0 =
        ((SapCursor.DecodeResult.Loaded) SapCursor.fromOffsetMap(firstBatch.get(0).sourceOffset()))
            .cursor();
    SapCursor c1 =
        ((SapCursor.DecodeResult.Loaded) SapCursor.fromOffsetMap(firstBatch.get(1).sourceOffset()))
            .cursor();
    assertEquals(c0.updatedAtEpochMs(), c1.updatedAtEpochMs());
    assertTrue(c1.isAfter(c0));
    firstTask.stop();

    // Resume a brand-new task from the last offset produced by batch 1
    Map<String, Object> part = SapCursor.sourcePartition("DEV", "100", SapObject.SALES_ORDER);
    Map<String, ?> resumeOffset = firstBatch.getLast().sourceOffset();
    SapSourceTask secondTask = new SapSourceTask(cfg -> mock, () -> 1735689606000L, ms -> {});
    secondTask.initialize(stubContext(Map.of(part, resumeOffset)));
    secondTask.start(baseProps(Map.of(SapSourceConfig.BATCH_SIZE_CONFIG, "10")));

    List<SourceRecord> secondBatch = secondTask.poll();
    assertEquals(2, secondBatch.size());
    List<String> ids1 =
        firstBatch.stream().map(r -> ((Struct) r.key()).getString("doc_id")).toList();
    List<String> ids2 =
        secondBatch.stream().map(r -> ((Struct) r.key()).getString("doc_id")).toList();
    Set<String> allIds = new HashSet<>(ids1);
    assertTrue(ids2.stream().noneMatch(allIds::contains));
    allIds.addAll(ids2);
    assertEquals(5, allIds.size());
    secondTask.stop();
  }

  @Test
  void transientErrorThrowsRetriableExceptionWithExponentialBackoffAndDoesNotAdvanceCursor() {
    List<Long> sleeps = new ArrayList<>();
    ScriptedClient scripted =
        scriptedClient(
            List.of(
                new SapClient.FetchResult.Failure(new SapError.TransientSapError("RFC timeout 1")),
                new SapClient.FetchResult.Failure(new SapError.TransientSapError("RFC timeout 2")),
                new SapClient.FetchResult.Failure(new SapError.TransientSapError("RFC timeout 3"))));
    SapSourceTask task = new SapSourceTask(cfg -> scripted.client(), () -> 1000L, sleeps::add);
    task.initialize(stubContext(Map.of()));
    task.start(baseProps(Map.of()));

    assertThrows(RetriableException.class, task::poll);
    assertThrows(RetriableException.class, task::poll);
    // 3rd consecutive failure exceeds maxConsecutiveRetries=2 -> fatal ConnectException
    assertThrows(ConnectException.class, task::poll);

    assertEquals(List.of(50L, 100L), sleeps);
    assertEquals(List.of(SapCursor.INITIAL), scripted.seenCursors().stream().distinct().toList());
    assertEquals(3L, task.metricsSnapshot().getRetriableErrorsTotal());
    assertEquals(1L, task.metricsSnapshot().getFatalErrorsTotal());
    task.stop();
  }

  @Test
  void poisonRecordWithErrorPolicyDlqEmitsDlqRecordWithDiagnosticHeadersAndAdvancesCursor() {
    SapError.PoisonRecordError poison =
        new SapError.PoisonRecordError(
            SapObject.SALES_ORDER,
            "VBAK-00000002",
            new SapCursor(1735689601000L, "VBAK-00000002"),
            "{\"broken\":true}",
            "Malformed IDoc",
            "IDOC_PARSE_ERROR");
    SapChangeEvent valid =
        new SapChangeEvent(
            "DEV",
            "100",
            SapObject.SALES_ORDER,
            "VBAK-00000003",
            "0000000100000003",
            OperationType.UPDATE,
            1735689602000L,
            "{\"NETWR\":1200}");
    ScriptedClient scripted =
        scriptedClient(
            List.of(
                new SapClient.FetchResult.Success(
                    new FetchBatch(
                        List.of(
                            new FetchBatch.Item.Poison(poison),
                            new FetchBatch.Item.Valid(valid))))));
    SapSourceTask task = new SapSourceTask(cfg -> scripted.client(), () -> 1735689603000L, ms -> {});
    task.initialize(stubContext(Map.of()));
    task.start(baseProps(Map.of(SapSourceConfig.ERROR_POLICY_CONFIG, "dlq")));

    List<SourceRecord> records = task.poll();
    assertEquals(2, records.size());

    SourceRecord dlq = records.get(0);
    assertEquals("sap.dlq", dlq.topic());
    assertEquals(
        "IDOC_PARSE_ERROR", dlq.headers().lastWithName(RecordBuilder.HEADER_ERROR_CODE).value());
    assertEquals(
        "test-sap-source", dlq.headers().lastWithName(RecordBuilder.HEADER_CONNECTOR_NAME).value());

    SourceRecord data = records.get(1);
    assertEquals("sap.sales-orders", data.topic());
    assertEquals(
        "test-sap-source", data.headers().lastWithName(RecordBuilder.HEADER_CONNECTOR_NAME).value());
    assertEquals(valid.cursor(), task.currentCursorFor(SapObject.SALES_ORDER));
    assertEquals(1L, task.metricsSnapshot().getDlqRecordsTotal());
    assertEquals(1L, task.metricsSnapshot().getRecordsPolledTotal());

    RecordMetadata meta =
        new RecordMetadata(new TopicPartition("sap.sales-orders", 0), 0L, 0, 0L, 0, 0);
    task.commitRecord(data, meta);
    assertEquals(1L, task.metricsSnapshot().getRecordsCommittedTotal());
    task.stop();
  }

  @Test
  void poisonRecordWithErrorPolicySkipDropsRecordAndAdvancesCursor() {
    SapError.PoisonRecordError poison =
        new SapError.PoisonRecordError(
            SapObject.SALES_ORDER,
            "VBAK-00000001",
            new SapCursor(1735689600000L, "VBAK-00000001"),
            "bad",
            "Corrupt segment");
    ScriptedClient scripted =
        scriptedClient(
            List.of(
                new SapClient.FetchResult.Success(
                    new FetchBatch(List.of(new FetchBatch.Item.Poison(poison))))));
    SapSourceTask task = new SapSourceTask(cfg -> scripted.client(), () -> 1735689601000L, ms -> {});
    task.initialize(stubContext(Map.of()));
    task.start(
        baseProps(
            Map.of(
                SapSourceConfig.ERROR_POLICY_CONFIG, "skip",
                SapSourceConfig.DLQ_TOPIC_CONFIG, "")));

    assertNull(task.poll());
    assertEquals(poison.cursor(), task.currentCursorFor(SapObject.SALES_ORDER));
    assertEquals(1L, task.metricsSnapshot().getSkippedRecordsTotal());
    task.stop();
  }

  @Test
  void poisonRecordWithErrorPolicyFailThrowsConnectExceptionImmediately() {
    SapError.PoisonRecordError poison =
        new SapError.PoisonRecordError(
            SapObject.SALES_ORDER,
            "VBAK-00000001",
            new SapCursor(1735689600000L, "VBAK-00000001"),
            "bad",
            "Corrupt segment");
    ScriptedClient scripted =
        scriptedClient(
            List.of(
                new SapClient.FetchResult.Success(
                    new FetchBatch(List.of(new FetchBatch.Item.Poison(poison))))));
    SapSourceTask task = new SapSourceTask(cfg -> scripted.client(), () -> 1735689601000L, ms -> {});
    task.initialize(stubContext(Map.of()));
    task.start(
        baseProps(
            Map.of(
                SapSourceConfig.ERROR_POLICY_CONFIG, "fail",
                SapSourceConfig.DLQ_TOPIC_CONFIG, "")));

    assertThrows(ConnectException.class, task::poll);
    assertEquals(1L, task.metricsSnapshot().getFatalErrorsTotal());
    task.stop();
  }

  @Test
  void corruptedOffsetInOffsetStorageReaderFailsFastOnStartAndUnregistersJmxMBean() {
    Map<String, Object> part = SapCursor.sourcePartition("DEV", "100", SapObject.SALES_ORDER);
    Map<String, Object> badOffset =
        Map.of(SapCursor.UPDATED_AT_KEY, "not-a-number", SapCursor.DOC_ID_KEY, "X");
    SapSourceTask task =
        new SapSourceTask(cfg -> new MockSapClient("DEV", "100"), () -> 0L, ms -> {});
    task.initialize(stubContext(Map.of(part, badOffset)));

    assertThrows(ConnectException.class, () -> task.start(baseProps(Map.of())));
    MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();
    assertFalse(mbeanServer.isRegistered(task.metricsSnapshot().objectName()));
  }

  @Test
  void mockSapClientRateLimitsLiveEventsBoundsRetentionAndResumesDocIdMonotonically() {
    AtomicLong nowMs = new AtomicLong(1735689700000L);
    MockSapClient mock = new MockSapClient("DEV", "100", 0, 0, 0, 1500L, 3, nowMs::get);
    SapCursor resumed = new SapCursor(1735689690000L, "VBAK-00000042");

    // First live event after resume gets VBAK-00000043 (no docId regression)
    SapClient.FetchResult.Success r1 =
        (SapClient.FetchResult.Success) mock.fetchChanges(SapObject.SALES_ORDER, resumed, 10);
    assertEquals(1, r1.batch().items().size());
    SapCursor c1 = r1.batch().items().getFirst().cursor();
    assertEquals("VBAK-00000043", c1.docId());

    // Immediate next poll before 1500ms returns empty (so task sleeps poll.interval.ms)
    nowMs.addAndGet(500L);
    SapClient.FetchResult.Success rEmpty =
        (SapClient.FetchResult.Success) mock.fetchChanges(SapObject.SALES_ORDER, c1, 10);
    assertTrue(rEmpty.batch().items().isEmpty());

    // Emit 5 more spaced ticks and verify retained buffer never exceeds cap (3)
    SapCursor cursor = c1;
    for (int i = 0; i < 5; i++) {
      nowMs.addAndGet(1500L);
      SapClient.FetchResult.Success r =
          (SapClient.FetchResult.Success) mock.fetchChanges(SapObject.SALES_ORDER, cursor, 10);
      assertEquals(1, r.batch().items().size());
      cursor = r.batch().items().getFirst().cursor();
    }

    assertEquals("VBAK-00000048", cursor.docId());
    assertTrue(mock.retainedCountFor(SapObject.SALES_ORDER) <= 3);
  }

  @Test
  void multiObjectPollPreservesConsecutiveRetriesGaugeWhenAnotherObjectSucceeds() {
    SapClient failingThenHealthy =
        (sapObject, afterCursor, maxBatchSize) -> {
          if (sapObject == SapObject.SALES_ORDER) {
            return new SapClient.FetchResult.Failure(new SapError.TransientSapError("RFC timeout"));
          }
          return new SapClient.FetchResult.Success(new FetchBatch(List.of()));
        };

    SapSourceTask task = new SapSourceTask(cfg -> failingThenHealthy, () -> 1000L, ms -> {});
    task.initialize(stubContext(Map.of()));
    task.start(baseProps(Map.of(SapSourceConfig.SAP_OBJECTS_CONFIG, "SALES_ORDER,MATERIAL")));

    assertThrows(RetriableException.class, task::poll);
    assertEquals(1, task.metricsSnapshot().getConsecutiveRetries());
    task.stop();
  }
}
