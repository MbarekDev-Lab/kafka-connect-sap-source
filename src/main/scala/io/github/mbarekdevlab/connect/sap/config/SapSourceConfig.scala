package io.github.mbarekdevlab.connect.sap.config

import io.github.mbarekdevlab.connect.sap.domain.SapObject
import java.util.{Map => JMap}
import org.apache.kafka.common.config.{AbstractConfig, ConfigDef}
import org.apache.kafka.common.config.ConfigDef.{Importance, Range, Type, ValidString}
import org.apache.kafka.common.config.types.Password
import scala.jdk.CollectionConverters.*

/** Typed configuration wrapper and `ConfigDef` definition for [[io.github.mbarekdevlab.connect.sap.SapSourceConnector]]. */
final class SapSourceConfig(originals: JMap[String, String])
    extends AbstractConfig(SapSourceConfig.configDef, originals):

  val sapSystemId: String = getString(SapSourceConfig.SapSystemIdConfig).trim
  val sapClientNumber: String = getString(SapSourceConfig.SapClientConfig).trim
  val sapObjects: List[SapObject] =
    getList(SapSourceConfig.SapObjectsConfig).asScala.toList.map { code =>
      SapObject.fromCode(code).fold(msg => throw new IllegalArgumentException(msg), identity)
    }
  val sapClientMode: String = getString(SapSourceConfig.SapClientModeConfig).trim
  val sapUsername: String = getString(SapSourceConfig.SapUsernameConfig).trim
  val sapPassword: Password = getPassword(SapSourceConfig.SapPasswordConfig)

  val topicPrefix: String = getString(SapSourceConfig.TopicPrefixConfig).trim
  val pollIntervalMs: Long = getLong(SapSourceConfig.PollIntervalMsConfig)
  val batchSize: Int = getInt(SapSourceConfig.BatchSizeConfig)

  val errorPolicy: ErrorPolicy =
    ErrorPolicy.fromString(getString(SapSourceConfig.ErrorPolicyConfig))
      .fold(msg => throw new IllegalArgumentException(msg), identity)
  val dlqTopic: String = getString(SapSourceConfig.DlqTopicConfig).trim

  val retryBackoffMs: Long = getLong(SapSourceConfig.RetryBackoffMsConfig)
  val retryMaxBackoffMs: Long = getLong(SapSourceConfig.RetryMaxBackoffMsConfig)
  val maxConsecutiveRetries: Int = getInt(SapSourceConfig.MaxConsecutiveRetriesConfig)

  val mockPoisonEveryN: Int = getInt(SapSourceConfig.MockPoisonEveryNConfig)
  val mockTransientFailureEveryN: Int = getInt(SapSourceConfig.MockTransientFailureEveryNConfig)
  val mockSeedRecords: Int = getInt(SapSourceConfig.MockSeedRecordsConfig)

  def topicFor(sapObject: SapObject): String =
    s"$topicPrefix.${sapObject.defaultTopicSuffix}"

object SapSourceConfig:
  // Config groups for Confluent Control Center / Connect REST UI readability
  private val GroupSap = "SAP Connection"
  private val GroupExtraction = "Extraction"
  private val GroupErrors = "Error Handling & Retries"
  private val GroupMock = "Mock Adapter (Dev/Test)"

  val SapSystemIdConfig = "sap.system.id"
  val SapClientConfig = "sap.client"
  val SapObjectsConfig = "sap.objects"
  val SapClientModeConfig = "sap.client.mode"
  val SapUsernameConfig = "sap.username"
  val SapPasswordConfig = "sap.password"

  val TopicPrefixConfig = "topic.prefix"
  val PollIntervalMsConfig = "poll.interval.ms"
  val BatchSizeConfig = "batch.size"

  val ErrorPolicyConfig = "error.policy"
  val DlqTopicConfig = "dlq.topic"

  val RetryBackoffMsConfig = "retry.backoff.ms"
  val RetryMaxBackoffMsConfig = "retry.max.backoff.ms"
  val MaxConsecutiveRetriesConfig = "retry.max.consecutive"

  val MockPoisonEveryNConfig = "mock.poison.every.n"
  val MockTransientFailureEveryNConfig = "mock.transient.failure.every.n"
  val MockSeedRecordsConfig = "mock.seed.records"

  val SupportedClientModes: List[String] = List("mock")

  private val TopicNameRegex = "^[a-zA-Z0-9._-]{1,200}$".r

  val configDef: ConfigDef = new ConfigDef()
    // SAP Connection
    .define(
      SapSystemIdConfig,
      Type.STRING,
      ConfigDef.NO_DEFAULT_VALUE,
      new ConfigDef.NonEmptyString(),
      Importance.HIGH,
      "SAP System ID (SID), e.g., PRD, QAS, or DEV. Included in Connect source partition keys.",
      GroupSap,
      1,
      ConfigDef.Width.SHORT,
      "SAP System ID"
    )
    .define(
      SapClientConfig,
      Type.STRING,
      "100",
      new ConfigDef.NonEmptyString(),
      Importance.HIGH,
      "SAP Client (Mandant), e.g., 100 or 800.",
      GroupSap,
      2,
      ConfigDef.Width.SHORT,
      "SAP Client"
    )
    .define(
      SapClientModeConfig,
      Type.STRING,
      "mock",
      ValidString.in(SupportedClientModes*),
      Importance.HIGH,
      "SAP adapter implementation. Currently 'mock' (RFC/IDoc simulator); extension point for 'jco' and 'odata'.",
      GroupSap,
      3,
      ConfigDef.Width.SHORT,
      "SAP Client Mode"
    )
    .define(
      SapUsernameConfig,
      Type.STRING,
      "",
      Importance.MEDIUM,
      "Technical SAP RFC/OData user. Prefer external ConfigProviders (e.g., Vault/file) in production.",
      GroupSap,
      4,
      ConfigDef.Width.MEDIUM,
      "SAP Username"
    )
    .define(
      SapPasswordConfig,
      Type.PASSWORD,
      new Password(""),
      Importance.MEDIUM,
      "Password for the technical SAP user (masked automatically in logs and REST responses).",
      GroupSap,
      5,
      ConfigDef.Width.MEDIUM,
      "SAP Password"
    )
    // Extraction
    .define(
      SapObjectsConfig,
      Type.LIST,
      ConfigDef.NO_DEFAULT_VALUE,
      Importance.HIGH,
      s"Comma-separated list of logical SAP objects to stream. Supported: ${SapObject.allCodes.mkString(", ")}.",
      GroupExtraction,
      1,
      ConfigDef.Width.LONG,
      "SAP Objects"
    )
    .define(
      TopicPrefixConfig,
      Type.STRING,
      "sap",
      new ConfigDef.NonEmptyString(),
      Importance.HIGH,
      "Prefix used to derive target topic names as `<prefix>.<object-suffix>`.",
      GroupExtraction,
      2,
      ConfigDef.Width.MEDIUM,
      "Topic Prefix"
    )
    .define(
      PollIntervalMsConfig,
      Type.LONG,
      1000L,
      Range.between(50L, 300000L),
      Importance.MEDIUM,
      "Sleep interval in milliseconds when a poll returns no new SAP changes.",
      GroupExtraction,
      3,
      ConfigDef.Width.SHORT,
      "Poll Interval (ms)"
    )
    .define(
      BatchSizeConfig,
      Type.INT,
      100,
      Range.between(1, 10000),
      Importance.MEDIUM,
      "Maximum number of SAP records requested per object per poll cycle.",
      GroupExtraction,
      4,
      ConfigDef.Width.SHORT,
      "Batch Size"
    )
    // Error Handling & Retries
    .define(
      ErrorPolicyConfig,
      Type.STRING,
      ErrorPolicy.Dlq.value,
      ValidString.in(ErrorPolicy.allValues*),
      Importance.HIGH,
      "Action on non-retryable poison records: 'fail' (halt task), 'skip' (drop & advance offset), or 'dlq' (emit to dlq.topic & advance offset).",
      GroupErrors,
      1,
      ConfigDef.Width.SHORT,
      "Poison Record Error Policy"
    )
    .define(
      DlqTopicConfig,
      Type.STRING,
      "",
      Importance.HIGH,
      "Target dead-letter topic required when error.policy=dlq.",
      GroupErrors,
      2,
      ConfigDef.Width.MEDIUM,
      "DLQ Topic"
    )
    .define(
      RetryBackoffMsConfig,
      Type.LONG,
      500L,
      Range.between(50L, 60000L),
      Importance.MEDIUM,
      "Initial exponential backoff in milliseconds after a transient SAP error.",
      GroupErrors,
      3,
      ConfigDef.Width.SHORT,
      "Retry Backoff (ms)"
    )
    .define(
      RetryMaxBackoffMsConfig,
      Type.LONG,
      30000L,
      Range.between(100L, 300000L),
      Importance.MEDIUM,
      "Maximum exponential backoff cap in milliseconds after repeated transient SAP errors.",
      GroupErrors,
      4,
      ConfigDef.Width.SHORT,
      "Max Retry Backoff (ms)"
    )
    .define(
      MaxConsecutiveRetriesConfig,
      Type.INT,
      10,
      Range.between(0, 1000),
      Importance.MEDIUM,
      "Consecutive transient failures tolerated before escalating to Fatal ConnectException (0 = retry indefinitely).",
      GroupErrors,
      5,
      ConfigDef.Width.SHORT,
      "Max Consecutive Retries"
    )
    // Mock adapter controls
    .define(
      MockPoisonEveryNConfig,
      Type.INT,
      0,
      Range.between(0, 100000),
      Importance.LOW,
      "If > 0, emit a synthetic poison record every Nth generated event to demonstrate DLQ/skip/fail handling.",
      GroupMock,
      1,
      ConfigDef.Width.SHORT,
      "Mock Poison Every N"
    )
    .define(
      MockTransientFailureEveryNConfig,
      Type.INT,
      0,
      Range.between(0, 100000),
      Importance.LOW,
      "If > 0, inject a synthetic transient RFC timeout every Nth fetch call to demonstrate retry/backoff.",
      GroupMock,
      2,
      ConfigDef.Width.SHORT,
      "Mock Transient Failure Every N"
    )
    .define(
      MockSeedRecordsConfig,
      Type.INT,
      5,
      Range.between(0, 10000),
      Importance.LOW,
      "Number of historical SAP records initially seeded per object when starting from an empty cursor.",
      GroupMock,
      3,
      ConfigDef.Width.SHORT,
      "Mock Seed Records"
    )

  /** Cross-field validation returning `configName -> errorMessage` pairs for `Connector.validate`. */
  def validateCrossField(values: JMap[String, String]): List[(String, String)] =
    val errors = scala.collection.mutable.ListBuffer.empty[(String, String)]
    val rawObjects = Option(values.get(SapObjectsConfig)).getOrElse("")
    val parsedObjects = rawObjects.split(",").iterator.map(_.trim).filter(_.nonEmpty).toList

    if parsedObjects.isEmpty then
      errors += SapObjectsConfig -> "Must specify at least one SAP object."
    else
      val invalid = parsedObjects.flatMap(code => SapObject.fromCode(code).left.toOption)
      invalid.foreach(msg => errors += SapObjectsConfig -> msg)

      val duplicates = parsedObjects.map(_.toUpperCase).groupBy(identity).collect { case (k, v) if v.size > 1 => k }.toList.sorted
      if duplicates.nonEmpty then
        errors += SapObjectsConfig -> s"Duplicate SAP objects are not allowed: ${duplicates.mkString(", ")}"

    val errorPolicyRaw = Option(values.get(ErrorPolicyConfig)).getOrElse(ErrorPolicy.Dlq.value)
    val dlqTopic = Option(values.get(DlqTopicConfig)).map(_.trim).getOrElse("")
    if errorPolicyRaw.equalsIgnoreCase(ErrorPolicy.Dlq.value) then
      if dlqTopic.isEmpty then
        errors += DlqTopicConfig -> s"Must be set when $ErrorPolicyConfig=dlq."
      else if !TopicNameRegex.matches(dlqTopic) then
        errors += DlqTopicConfig -> s"Invalid Kafka topic name '$dlqTopic'."

    val topicPrefix = Option(values.get(TopicPrefixConfig)).map(_.trim).getOrElse("sap")
    if !TopicNameRegex.matches(topicPrefix) then
      errors += TopicPrefixConfig -> s"Invalid topic prefix '$topicPrefix'."

    val backoff = Option(values.get(RetryBackoffMsConfig)).flatMap(_.toLongOption).getOrElse(500L)
    val maxBackoff = Option(values.get(RetryMaxBackoffMsConfig)).flatMap(_.toLongOption).getOrElse(30000L)
    if maxBackoff < backoff then
      errors += RetryMaxBackoffMsConfig -> s"Must be >= $RetryBackoffMsConfig ($backoff ms)."

    errors.toList
