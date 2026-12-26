package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig
import java.util.{ArrayList => JArrayList, HashMap => JHashMap, List => JList, Map => JMap}
import org.apache.kafka.common.config.{Config, ConfigDef}
import org.apache.kafka.connect.connector.Task
import org.apache.kafka.connect.source.{ExactlyOnceSupport, SourceConnector}
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters.*

/** Kafka Connect `SourceConnector` plugin for SAP delta extraction.
  *
  * Responsibilities:
  * - Validate single-field and cross-field connector configurations (`validate()`).
  * - Deterministically partition configured `sap.objects` across up to `maxTasks` tasks.
  * - Declare version and exactly-once capability contract clearly for Kafka 4.x workers.
  */
final class SapSourceConnector extends SourceConnector:
  private val logger = LoggerFactory.getLogger(classOf[SapSourceConnector])

  @volatile private var rawProps: JMap[String, String] = new JHashMap()
  @volatile private var parsedConfig: Option[SapSourceConfig] = None

  override def version(): String = SapSourceConnector.Version

  override def config(): ConfigDef = SapSourceConfig.configDef

  override def taskClass(): Class[? <: Task] = classOf[SapSourceTask]

  override def validate(connectorConfigs: JMap[String, String]): Config =
    val configResult = super.validate(connectorConfigs)
    val byName = configResult.configValues().asScala.map(cv => cv.name() -> cv).toMap
    SapSourceConfig.validateCrossField(connectorConfigs).foreach { case (name, message) =>
      byName.get(name).foreach(_.addErrorMessage(message))
    }
    configResult

  override def start(props: JMap[String, String]): Unit =
    val cfg = new SapSourceConfig(props)
    val crossErrors = SapSourceConfig.validateCrossField(props)
    if crossErrors.nonEmpty then
      val details = crossErrors.map { case (k, v) => s"$k: $v" }.mkString("; ")
      throw new org.apache.kafka.connect.errors.ConnectException(s"Invalid SAP connector configuration: $details")

    rawProps = new JHashMap(props)
    parsedConfig = Some(cfg)
    logger.info(
      "Started SapSourceConnector v{} for SID={} client={} objects={} errorPolicy={}",
      version(),
      cfg.sapSystemId,
      cfg.sapClientNumber,
      cfg.sapObjects.map(_.code).mkString(","),
      cfg.errorPolicy.value
    )

  /** Distributes logical SAP objects across tasks using round-robin partitioning.
    *
    * Caps the emitted task count at `sap.objects.size` so idle tasks are never spawned.
    * Each task receives a unique `sap.task.id` for deterministic logging and JMX MBean naming.
    */
  override def taskConfigs(maxTasks: Int): JList[JMap[String, String]] =
    val cfg = parsedConfig.getOrElse(
      throw new IllegalStateException("taskConfigs called before start()")
    )
    if maxTasks <= 0 then
      throw new IllegalArgumentException(s"maxTasks must be positive, got $maxTasks")

    val objects = cfg.sapObjects.map(_.code)
    val taskCount = math.min(maxTasks, objects.size)
    val buckets = Array.fill(taskCount)(scala.collection.mutable.ListBuffer.empty[String])
    objects.zipWithIndex.foreach { case (obj, idx) =>
      buckets(idx % taskCount) += obj
    }

    val result = new JArrayList[JMap[String, String]](taskCount)
    for i <- 0 until taskCount do
      val taskProps = new JHashMap[String, String](rawProps)
      taskProps.put(SapSourceConfig.SapObjectsConfig, buckets(i).mkString(","))
      taskProps.put(SapSourceConnector.TaskIdConfig, s"task-$i")
      taskProps.put(
        SapSourceConnector.ConnectorNameConfig,
        Option(rawProps.get("name")).getOrElse(s"sap-source-${cfg.sapSystemId.toLowerCase}")
      )
      result.add(taskProps)

    logger.info("Allocated {} task(s) across {} SAP object(s)", taskCount, objects.size)
    result

  override def stop(): Unit =
    logger.info("Stopped SapSourceConnector")
    parsedConfig = None

  /** Explicitly declares UNSUPPORTED until the underlying SAP adapter provides transactional
    * source snapshots; delivery guarantee is at-least-once with deterministic composite keys
    * for idempotent downstream upserts (KIP-618 contract).
    */
  override def exactlyOnceSupport(connectorConfig: JMap[String, String]): ExactlyOnceSupport =
    ExactlyOnceSupport.UNSUPPORTED

object SapSourceConnector:
  val Version = "0.1.0-SNAPSHOT"
  val TaskIdConfig = "sap.task.id"
  val ConnectorNameConfig = "sap.connector.name"
