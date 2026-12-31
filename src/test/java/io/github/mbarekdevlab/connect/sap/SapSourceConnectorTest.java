package io.github.mbarekdevlab.connect.sap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.junit.jupiter.api.Test;

public final class SapSourceConnectorTest {

  private static HashMap<String, String> baseProps(String objects) {
    HashMap<String, String> map = new HashMap<>();
    map.put("name", "sap-prd-source");
    map.put(SapSourceConfig.SAP_SYSTEM_ID_CONFIG, "PRD");
    map.put(SapSourceConfig.SAP_OBJECTS_CONFIG, objects);
    map.put(SapSourceConfig.ERROR_POLICY_CONFIG, "dlq");
    map.put(SapSourceConfig.DLQ_TOPIC_CONFIG, "sap.prd.dlq");
    return map;
  }

  @Test
  void exposesTaskClassVersionAndExplicitKip618ExactlyOnceSupport() {
    SapSourceConnector connector = new SapSourceConnector();
    assertEquals(SapSourceTask.class, connector.taskClass());
    assertEquals(SapSourceConnector.VERSION, connector.version());
    assertEquals(
        ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(baseProps("SALES_ORDER")));
  }

  @Property
  void taskConfigsAssignsEverySapObjectExactlyOnceAndCapsIdleTasks(
      @ForAll @IntRange(min = 1, max = 3) int numObjects,
      @ForAll @IntRange(min = 1, max = 10) int maxTasks) {
    List<String> objectsList = List.of("SALES_ORDER", "BUSINESS_PARTNER", "MATERIAL");
    List<String> subset = objectsList.subList(0, numObjects);
    SapSourceConnector connector = new SapSourceConnector();
    connector.start(baseProps(String.join(",", subset)));
    List<Map<String, String>> tasks = connector.taskConfigs(maxTasks);

    assertEquals(Math.min(maxTasks, numObjects), tasks.size());
    List<String> assigned =
        tasks.stream()
            .flatMap(t -> Arrays.stream(t.get(SapSourceConfig.SAP_OBJECTS_CONFIG).split(",")))
            .sorted()
            .toList();
    assertEquals(subset.stream().sorted().toList(), assigned);
    long distinctTaskIds =
        tasks.stream().map(t -> t.get(SapSourceConnector.TASK_ID_CONFIG)).distinct().count();
    assertEquals(tasks.size(), distinctTaskIds);
    connector.stop();
  }

  @Test
  void validateSurfacesCrossFieldErrorsOnCorrespondingConfigValue() {
    SapSourceConnector connector = new SapSourceConnector();
    HashMap<String, String> invalid = baseProps("SALES_ORDER");
    invalid.put(SapSourceConfig.DLQ_TOPIC_CONFIG, "");
    Config result = connector.validate(invalid);
    List<String> dlqErrors =
        result.configValues().stream()
            .filter(cv -> cv.name().equals(SapSourceConfig.DLQ_TOPIC_CONFIG))
            .findFirst()
            .orElseThrow()
            .errorMessages();
    assertFalse(dlqErrors.isEmpty());
  }

  @Test
  void startFailsFastOnInvalidCrossFieldConfiguration() {
    SapSourceConnector connector = new SapSourceConnector();
    HashMap<String, String> invalid = baseProps("SALES_ORDER");
    invalid.put(SapSourceConfig.DLQ_TOPIC_CONFIG, "");
    assertThrows(ConnectException.class, () -> connector.start(invalid));
  }
}
