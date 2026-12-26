package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig
import java.util.{HashMap => JHashMap}
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.ExactlyOnceSupport
import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import scala.jdk.CollectionConverters.*

final class SapSourceConnectorSpec extends AnyFunSuite with Matchers with ScalaCheckPropertyChecks:

  private def baseProps(objects: String): JHashMap[String, String] =
    val map = new JHashMap[String, String]()
    map.put("name", "sap-prd-source")
    map.put(SapSourceConfig.SapSystemIdConfig, "PRD")
    map.put(SapSourceConfig.SapObjectsConfig, objects)
    map.put(SapSourceConfig.ErrorPolicyConfig, "dlq")
    map.put(SapSourceConfig.DlqTopicConfig, "sap.prd.dlq")
    map

  test("exposes task class, version, and explicit KIP-618 exactly-once support"):
    val connector = new SapSourceConnector()
    connector.taskClass() shouldBe classOf[SapSourceTask]
    connector.version() shouldBe SapSourceConnector.Version
    connector.exactlyOnceSupport(baseProps("SALES_ORDER")) shouldBe ExactlyOnceSupport.UNSUPPORTED

  test("taskConfigs assigns every SAP object exactly once and caps idle tasks (property)"):
    val objectsList = List("SALES_ORDER", "BUSINESS_PARTNER", "MATERIAL")
    forAll(Gen.chooseNum(1, 3), Gen.chooseNum(1, 10)) { (numObjects, maxTasks) =>
      val subset = objectsList.take(numObjects)
      val connector = new SapSourceConnector()
      connector.start(baseProps(subset.mkString(",")))
      val tasks = connector.taskConfigs(maxTasks).asScala.toList

      tasks.size shouldBe math.min(maxTasks, numObjects)
      val assigned = tasks.flatMap(_.get(SapSourceConfig.SapObjectsConfig).split(",").toList)
      assigned.sorted shouldBe subset.sorted
      tasks.map(_.get(SapSourceConnector.TaskIdConfig)).distinct.size shouldBe tasks.size
      connector.stop()
    }

  test("validate surfaces cross-field errors on the corresponding ConfigValue"):
    val connector = new SapSourceConnector()
    val invalid = baseProps("SALES_ORDER")
    invalid.put(SapSourceConfig.DlqTopicConfig, "")
    val result = connector.validate(invalid)
    val dlqErrors = result.configValues().asScala.find(_.name() == SapSourceConfig.DlqTopicConfig).get.errorMessages()
    dlqErrors should not be empty

  test("start fails fast on invalid cross-field configuration"):
    val connector = new SapSourceConnector()
    val invalid = baseProps("SALES_ORDER")
    invalid.put(SapSourceConfig.DlqTopicConfig, "")
    an[ConnectException] should be thrownBy connector.start(invalid)
