package io.github.mbarekdevlab.connect.sap;

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kafka Connect {@link SourceConnector} plugin for SAP delta extraction.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Validate single-field and cross-field connector configurations ({@code validate()}).
 *   <li>Deterministically partition configured {@code sap.objects} across up to {@code maxTasks} tasks.
 *   <li>Declare version and exactly-once capability contract clearly for Kafka 4.x workers.
 * </ul>
 */
public final class SapSourceConnector extends SourceConnector {
  private static final Logger LOGGER = LoggerFactory.getLogger(SapSourceConnector.class);

  public static final String VERSION = "0.1.0-SNAPSHOT";
  public static final String TASK_ID_CONFIG = "sap.task.id";
  public static final String CONNECTOR_NAME_CONFIG = "sap.connector.name";

  private volatile Map<String, String> rawProps = new HashMap<>();
  private volatile SapSourceConfig parsedConfig = null;

  @Override
  public String version() {
    return VERSION;
  }

  @Override
  public ConfigDef config() {
    return SapSourceConfig.CONFIG_DEF;
  }

  @Override
  public Class<? extends Task> taskClass() {
    return SapSourceTask.class;
  }

  @Override
  public Config validate(Map<String, String> connectorConfigs) {
    Config configResult = super.validate(connectorConfigs);
    Map<String, ConfigValue> byName =
        configResult.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, cv -> cv, (a, b) -> a));
    for (Map.Entry<String, String> err : SapSourceConfig.validateCrossField(connectorConfigs)) {
      ConfigValue cv = byName.get(err.getKey());
      if (cv != null) {
        cv.addErrorMessage(err.getValue());
      }
    }
    return configResult;
  }

  @Override
  public void start(Map<String, String> props) {
    SapSourceConfig cfg = new SapSourceConfig(props);
    List<Map.Entry<String, String>> crossErrors = SapSourceConfig.validateCrossField(props);
    if (!crossErrors.isEmpty()) {
      String details =
          crossErrors.stream()
              .map(e -> e.getKey() + ": " + e.getValue())
              .collect(Collectors.joining("; "));
      throw new ConnectException("Invalid SAP connector configuration: " + details);
    }

    this.rawProps = new HashMap<>(props);
    this.parsedConfig = cfg;
    LOGGER.info(
        "Started SapSourceConnector v{} for SID={} client={} objects={} errorPolicy={}",
        version(),
        cfg.sapSystemId(),
        cfg.sapClientNumber(),
        cfg.sapObjects().stream().map(SapObject::code).collect(Collectors.joining(",")),
        cfg.errorPolicy().value());
  }

  /**
   * Distributes logical SAP objects across tasks using round-robin partitioning.
   *
   * <p>Caps the emitted task count at {@code sap.objects.size()} so idle tasks are never spawned.
   * Each task receives a unique {@code sap.task.id} for deterministic logging and JMX MBean naming.
   */
  @Override
  public List<Map<String, String>> taskConfigs(int maxTasks) {
    SapSourceConfig cfg = this.parsedConfig;
    if (cfg == null) {
      throw new IllegalStateException("taskConfigs called before start()");
    }
    if (maxTasks <= 0) {
      throw new IllegalArgumentException("maxTasks must be positive, got " + maxTasks);
    }

    List<String> objects = cfg.sapObjects().stream().map(SapObject::code).toList();
    int taskCount = Math.min(maxTasks, objects.size());
    List<List<String>> buckets = new ArrayList<>(taskCount);
    for (int i = 0; i < taskCount; i++) {
      buckets.add(new ArrayList<>());
    }
    for (int idx = 0; idx < objects.size(); idx++) {
      buckets.get(idx % taskCount).add(objects.get(idx));
    }

    List<Map<String, String>> result = new ArrayList<>(taskCount);
    String connectorName =
        rawProps.getOrDefault("name", "sap-source-" + cfg.sapSystemId().toLowerCase(java.util.Locale.ROOT));
    for (int i = 0; i < taskCount; i++) {
      Map<String, String> taskProps = new HashMap<>(rawProps);
      taskProps.put(SapSourceConfig.SAP_OBJECTS_CONFIG, String.join(",", buckets.get(i)));
      taskProps.put(TASK_ID_CONFIG, "task-" + i);
      taskProps.put(CONNECTOR_NAME_CONFIG, connectorName);
      result.add(taskProps);
    }

    LOGGER.info("Allocated {} task(s) across {} SAP object(s)", taskCount, objects.size());
    return result;
  }

  @Override
  public void stop() {
    LOGGER.info("Stopped SapSourceConnector");
    this.parsedConfig = null;
  }

  /**
   * Explicitly declares {@link ExactlyOnceSupport#UNSUPPORTED} until the underlying SAP adapter
   * provides transactional source snapshots; delivery guarantee is at-least-once with deterministic
   * composite keys for idempotent downstream upserts (KIP-618 contract).
   */
  @Override
  public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
    return ExactlyOnceSupport.UNSUPPORTED;
  }
}
