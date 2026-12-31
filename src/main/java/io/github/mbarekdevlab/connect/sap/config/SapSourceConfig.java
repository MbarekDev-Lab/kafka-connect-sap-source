package io.github.mbarekdevlab.connect.sap.config;

import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.ValidString;
import org.apache.kafka.common.config.types.Password;

/**
 * Typed configuration wrapper and {@link ConfigDef} definition for
 * {@link io.github.mbarekdevlab.connect.sap.SapSourceConnector}.
 */
public final class SapSourceConfig extends AbstractConfig {
  // Config groups for Confluent Control Center / Connect REST UI readability
  private static final String GROUP_SAP = "SAP Connection";
  private static final String GROUP_EXTRACTION = "Extraction";
  private static final String GROUP_ERRORS = "Error Handling & Retries";
  private static final String GROUP_MOCK = "Mock Adapter (Dev/Test)";

  public static final String SAP_SYSTEM_ID_CONFIG = "sap.system.id";
  public static final String SAP_CLIENT_CONFIG = "sap.client";
  public static final String SAP_OBJECTS_CONFIG = "sap.objects";
  public static final String SAP_CLIENT_MODE_CONFIG = "sap.client.mode";
  public static final String SAP_USERNAME_CONFIG = "sap.username";
  public static final String SAP_PASSWORD_CONFIG = "sap.password";

  public static final String TOPIC_PREFIX_CONFIG = "topic.prefix";
  public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
  public static final String BATCH_SIZE_CONFIG = "batch.size";

  public static final String ERROR_POLICY_CONFIG = "error.policy";
  public static final String DLQ_TOPIC_CONFIG = "dlq.topic";

  public static final String RETRY_BACKOFF_MS_CONFIG = "retry.backoff.ms";
  public static final String RETRY_MAX_BACKOFF_MS_CONFIG = "retry.max.backoff.ms";
  public static final String MAX_CONSECUTIVE_RETRIES_CONFIG = "retry.max.consecutive";

  public static final String MOCK_POISON_EVERY_N_CONFIG = "mock.poison.every.n";
  public static final String MOCK_TRANSIENT_FAILURE_EVERY_N_CONFIG = "mock.transient.failure.every.n";
  public static final String MOCK_SEED_RECORDS_CONFIG = "mock.seed.records";

  public static final List<String> SUPPORTED_CLIENT_MODES = List.of("mock");

  private static final Pattern TOPIC_NAME_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,200}$");

  public static final ConfigDef CONFIG_DEF =
      new ConfigDef()
          // SAP Connection
          .define(
              SAP_SYSTEM_ID_CONFIG,
              Type.STRING,
              ConfigDef.NO_DEFAULT_VALUE,
              new ConfigDef.NonEmptyString(),
              Importance.HIGH,
              "SAP System ID (SID), e.g., PRD, QAS, or DEV. Included in Connect source partition keys.",
              GROUP_SAP,
              1,
              ConfigDef.Width.SHORT,
              "SAP System ID")
          .define(
              SAP_CLIENT_CONFIG,
              Type.STRING,
              "100",
              new ConfigDef.NonEmptyString(),
              Importance.HIGH,
              "SAP Client (Mandant), e.g., 100 or 800.",
              GROUP_SAP,
              2,
              ConfigDef.Width.SHORT,
              "SAP Client")
          .define(
              SAP_CLIENT_MODE_CONFIG,
              Type.STRING,
              "mock",
              ValidString.in(SUPPORTED_CLIENT_MODES.toArray(String[]::new)),
              Importance.HIGH,
              "SAP adapter implementation. Currently 'mock' (RFC/IDoc simulator); extension point for 'jco' and 'odata'.",
              GROUP_SAP,
              3,
              ConfigDef.Width.SHORT,
              "SAP Client Mode")
          .define(
              SAP_USERNAME_CONFIG,
              Type.STRING,
              "",
              Importance.MEDIUM,
              "Technical SAP RFC/OData user. Prefer external ConfigProviders (e.g., Vault/file) in production.",
              GROUP_SAP,
              4,
              ConfigDef.Width.MEDIUM,
              "SAP Username")
          .define(
              SAP_PASSWORD_CONFIG,
              Type.PASSWORD,
              new Password(""),
              Importance.MEDIUM,
              "Password for the technical SAP user (masked automatically in logs and REST responses).",
              GROUP_SAP,
              5,
              ConfigDef.Width.MEDIUM,
              "SAP Password")
          // Extraction
          .define(
              SAP_OBJECTS_CONFIG,
              Type.LIST,
              ConfigDef.NO_DEFAULT_VALUE,
              Importance.HIGH,
              "Comma-separated list of logical SAP objects to stream. Supported: "
                  + String.join(", ", SapObject.ALL_CODES)
                  + ".",
              GROUP_EXTRACTION,
              1,
              ConfigDef.Width.LONG,
              "SAP Objects")
          .define(
              TOPIC_PREFIX_CONFIG,
              Type.STRING,
              "sap",
              new ConfigDef.NonEmptyString(),
              Importance.HIGH,
              "Prefix used to derive target topic names as `<prefix>.<object-suffix>`.",
              GROUP_EXTRACTION,
              2,
              ConfigDef.Width.MEDIUM,
              "Topic Prefix")
          .define(
              POLL_INTERVAL_MS_CONFIG,
              Type.LONG,
              1000L,
              Range.between(50L, 300000L),
              Importance.MEDIUM,
              "Sleep interval in milliseconds when a poll returns no new SAP changes.",
              GROUP_EXTRACTION,
              3,
              ConfigDef.Width.SHORT,
              "Poll Interval (ms)")
          .define(
              BATCH_SIZE_CONFIG,
              Type.INT,
              100,
              Range.between(1, 10000),
              Importance.MEDIUM,
              "Maximum number of SAP records requested per object per poll cycle.",
              GROUP_EXTRACTION,
              4,
              ConfigDef.Width.SHORT,
              "Batch Size")
          // Error Handling & Retries
          .define(
              ERROR_POLICY_CONFIG,
              Type.STRING,
              ErrorPolicy.DLQ.value(),
              ValidString.in(ErrorPolicy.ALL_VALUES.toArray(String[]::new)),
              Importance.HIGH,
              "Action on non-retryable poison records: 'fail' (halt task), 'skip' (drop & advance offset), or 'dlq' (emit to dlq.topic & advance offset).",
              GROUP_ERRORS,
              1,
              ConfigDef.Width.SHORT,
              "Poison Record Error Policy")
          .define(
              DLQ_TOPIC_CONFIG,
              Type.STRING,
              "",
              Importance.HIGH,
              "Target dead-letter topic required when error.policy=dlq.",
              GROUP_ERRORS,
              2,
              ConfigDef.Width.MEDIUM,
              "DLQ Topic")
          .define(
              RETRY_BACKOFF_MS_CONFIG,
              Type.LONG,
              500L,
              Range.between(50L, 60000L),
              Importance.MEDIUM,
              "Initial exponential backoff in milliseconds after a transient SAP error.",
              GROUP_ERRORS,
              3,
              ConfigDef.Width.SHORT,
              "Retry Backoff (ms)")
          .define(
              RETRY_MAX_BACKOFF_MS_CONFIG,
              Type.LONG,
              30000L,
              Range.between(100L, 300000L),
              Importance.MEDIUM,
              "Maximum exponential backoff cap in milliseconds after repeated transient SAP errors.",
              GROUP_ERRORS,
              4,
              ConfigDef.Width.SHORT,
              "Max Retry Backoff (ms)")
          .define(
              MAX_CONSECUTIVE_RETRIES_CONFIG,
              Type.INT,
              10,
              Range.between(0, 1000),
              Importance.MEDIUM,
              "Consecutive transient failures tolerated before escalating to Fatal ConnectException (0 = retry indefinitely).",
              GROUP_ERRORS,
              5,
              ConfigDef.Width.SHORT,
              "Max Consecutive Retries")
          // Mock adapter controls
          .define(
              MOCK_POISON_EVERY_N_CONFIG,
              Type.INT,
              0,
              Range.between(0, 100000),
              Importance.LOW,
              "If > 0, emit a synthetic poison record every Nth generated event to demonstrate DLQ/skip/fail handling.",
              GROUP_MOCK,
              1,
              ConfigDef.Width.SHORT,
              "Mock Poison Every N")
          .define(
              MOCK_TRANSIENT_FAILURE_EVERY_N_CONFIG,
              Type.INT,
              0,
              Range.between(0, 100000),
              Importance.LOW,
              "If > 0, inject a synthetic transient RFC timeout every Nth fetch call to demonstrate retry/backoff.",
              GROUP_MOCK,
              2,
              ConfigDef.Width.SHORT,
              "Mock Transient Failure Every N")
          .define(
              MOCK_SEED_RECORDS_CONFIG,
              Type.INT,
              5,
              Range.between(0, 10000),
              Importance.LOW,
              "Number of historical SAP records initially seeded per object when starting from an empty cursor.",
              GROUP_MOCK,
              3,
              ConfigDef.Width.SHORT,
              "Mock Seed Records");

  private final String sapSystemId;
  private final String sapClientNumber;
  private final List<SapObject> sapObjects;
  private final String sapClientMode;
  private final String sapUsername;
  private final Password sapPassword;

  private final String topicPrefix;
  private final long pollIntervalMs;
  private final int batchSize;

  private final ErrorPolicy errorPolicy;
  private final String dlqTopic;

  private final long retryBackoffMs;
  private final long retryMaxBackoffMs;
  private final int maxConsecutiveRetries;

  private final int mockPoisonEveryN;
  private final int mockTransientFailureEveryN;
  private final int mockSeedRecords;

  public SapSourceConfig(Map<String, String> originals) {
    super(CONFIG_DEF, originals);
    this.sapSystemId = getString(SAP_SYSTEM_ID_CONFIG).trim();
    this.sapClientNumber = getString(SAP_CLIENT_CONFIG).trim();
    this.sapObjects = getList(SAP_OBJECTS_CONFIG).stream().map(SapObject::fromCodeOrThrow).toList();
    this.sapClientMode = getString(SAP_CLIENT_MODE_CONFIG).trim();
    this.sapUsername = getString(SAP_USERNAME_CONFIG).trim();
    this.sapPassword = getPassword(SAP_PASSWORD_CONFIG);

    this.topicPrefix = getString(TOPIC_PREFIX_CONFIG).trim();
    this.pollIntervalMs = getLong(POLL_INTERVAL_MS_CONFIG);
    this.batchSize = getInt(BATCH_SIZE_CONFIG);

    this.errorPolicy = ErrorPolicy.fromStringOrThrow(getString(ERROR_POLICY_CONFIG));
    this.dlqTopic = getString(DLQ_TOPIC_CONFIG).trim();

    this.retryBackoffMs = getLong(RETRY_BACKOFF_MS_CONFIG);
    this.retryMaxBackoffMs = getLong(RETRY_MAX_BACKOFF_MS_CONFIG);
    this.maxConsecutiveRetries = getInt(MAX_CONSECUTIVE_RETRIES_CONFIG);

    this.mockPoisonEveryN = getInt(MOCK_POISON_EVERY_N_CONFIG);
    this.mockTransientFailureEveryN = getInt(MOCK_TRANSIENT_FAILURE_EVERY_N_CONFIG);
    this.mockSeedRecords = getInt(MOCK_SEED_RECORDS_CONFIG);
  }

  public String sapSystemId() {
    return sapSystemId;
  }

  public String sapClientNumber() {
    return sapClientNumber;
  }

  public List<SapObject> sapObjects() {
    return sapObjects;
  }

  public String sapClientMode() {
    return sapClientMode;
  }

  public String sapUsername() {
    return sapUsername;
  }

  public Password sapPassword() {
    return sapPassword;
  }

  public String topicPrefix() {
    return topicPrefix;
  }

  public long pollIntervalMs() {
    return pollIntervalMs;
  }

  public int batchSize() {
    return batchSize;
  }

  public ErrorPolicy errorPolicy() {
    return errorPolicy;
  }

  public String dlqTopic() {
    return dlqTopic;
  }

  public long retryBackoffMs() {
    return retryBackoffMs;
  }

  public long retryMaxBackoffMs() {
    return retryMaxBackoffMs;
  }

  public int maxConsecutiveRetries() {
    return maxConsecutiveRetries;
  }

  public int mockPoisonEveryN() {
    return mockPoisonEveryN;
  }

  public int mockTransientFailureEveryN() {
    return mockTransientFailureEveryN;
  }

  public int mockSeedRecords() {
    return mockSeedRecords;
  }

  public String topicFor(SapObject sapObject) {
    return topicPrefix + "." + sapObject.defaultTopicSuffix();
  }

  /** Cross-field validation returning {@code configName -> errorMessage} pairs for {@code Connector.validate}. */
  public static List<Map.Entry<String, String>> validateCrossField(Map<String, String> values) {
    List<Map.Entry<String, String>> errors = new ArrayList<>();
    String rawObjects = values.getOrDefault(SAP_OBJECTS_CONFIG, "");
    if (rawObjects == null) {
      rawObjects = "";
    }
    List<String> parsedObjects =
        Arrays.stream(rawObjects.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .toList();

    if (parsedObjects.isEmpty()) {
      errors.add(Map.entry(SAP_OBJECTS_CONFIG, "Must specify at least one SAP object."));
    } else {
      for (String code : parsedObjects) {
        if (SapObject.findByCode(code).isEmpty()) {
          errors.add(Map.entry(SAP_OBJECTS_CONFIG, SapObject.unsupportedMessage(code)));
        }
      }

      Map<String, Long> counts =
          parsedObjects.stream()
              .collect(
                  Collectors.groupingBy(
                      s -> s.toUpperCase(Locale.ROOT), LinkedHashMap::new, Collectors.counting()));
      List<String> duplicates =
          counts.entrySet().stream()
              .filter(e -> e.getValue() > 1)
              .map(Map.Entry::getKey)
              .sorted()
              .toList();
      if (!duplicates.isEmpty()) {
        errors.add(
            Map.entry(
                SAP_OBJECTS_CONFIG,
                "Duplicate SAP objects are not allowed: " + String.join(", ", duplicates)));
      }
    }

    String errorPolicyRaw = values.get(ERROR_POLICY_CONFIG);
    if (errorPolicyRaw == null) {
      errorPolicyRaw = ErrorPolicy.DLQ.value();
    }
    String rawDlqTopic = values.get(DLQ_TOPIC_CONFIG);
    String dlqTopic = rawDlqTopic == null ? "" : rawDlqTopic.trim();
    if (errorPolicyRaw.equalsIgnoreCase(ErrorPolicy.DLQ.value())) {
      if (dlqTopic.isEmpty()) {
        errors.add(
            Map.entry(DLQ_TOPIC_CONFIG, "Must be set when " + ERROR_POLICY_CONFIG + "=dlq."));
      } else if (!TOPIC_NAME_PATTERN.matcher(dlqTopic).matches()) {
        errors.add(Map.entry(DLQ_TOPIC_CONFIG, "Invalid Kafka topic name '" + dlqTopic + "'."));
      }
    }

    String rawPrefix = values.get(TOPIC_PREFIX_CONFIG);
    String topicPrefix = rawPrefix == null ? "sap" : rawPrefix.trim();
    if (!TOPIC_NAME_PATTERN.matcher(topicPrefix).matches()) {
      errors.add(Map.entry(TOPIC_PREFIX_CONFIG, "Invalid topic prefix '" + topicPrefix + "'."));
    }

    long backoff = parseLongOrDefault(values.get(RETRY_BACKOFF_MS_CONFIG), 500L);
    long maxBackoff = parseLongOrDefault(values.get(RETRY_MAX_BACKOFF_MS_CONFIG), 30000L);
    if (maxBackoff < backoff) {
      errors.add(
          Map.entry(
              RETRY_MAX_BACKOFF_MS_CONFIG,
              "Must be >= " + RETRY_BACKOFF_MS_CONFIG + " (" + backoff + " ms)."));
    }

    return errors;
  }

  private static long parseLongOrDefault(String raw, long defaultValue) {
    if (raw == null) {
      return defaultValue;
    }
    try {
      return Long.parseLong(raw.trim());
    } catch (NumberFormatException ignored) {
      return defaultValue;
    }
  }
}
