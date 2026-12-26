package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.config.{ErrorPolicy, SapSourceConfig}
import io.github.mbarekdevlab.connect.sap.domain.SapObject
import java.util.{HashMap => JHashMap}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class SapSourceConfigSpec extends AnyFunSuite with Matchers:

  private def validProps(overrides: (String, String)*): JHashMap[String, String] =
    val map = new JHashMap[String, String]()
    map.put(SapSourceConfig.SapSystemIdConfig, "DEV")
    map.put(SapSourceConfig.SapClientConfig, "100")
    map.put(SapSourceConfig.SapObjectsConfig, "SALES_ORDER,MATERIAL")
    map.put(SapSourceConfig.TopicPrefixConfig, "sap.dev")
    map.put(SapSourceConfig.ErrorPolicyConfig, "dlq")
    map.put(SapSourceConfig.DlqTopicConfig, "sap.dev.dlq")
    map.put(SapSourceConfig.SapPasswordConfig, "super-secret")
    overrides.foreach { case (k, v) => map.put(k, v) }
    map

  test("parses valid configuration and masks password"):
    val cfg = new SapSourceConfig(validProps())
    cfg.sapSystemId shouldBe "DEV"
    cfg.sapObjects shouldBe List(SapObject.SalesOrder, SapObject.Material)
    cfg.errorPolicy shouldBe ErrorPolicy.Dlq
    cfg.topicFor(SapObject.SalesOrder) shouldBe "sap.dev.sales-orders"
    cfg.topicFor(SapObject.Material) shouldBe "sap.dev.materials"
    cfg.sapPassword.toString should not include "super-secret"
    cfg.sapPassword.value() shouldBe "super-secret"

  test("cross-field validation passes for valid configuration"):
    SapSourceConfig.validateCrossField(validProps()) shouldBe empty

  test("requires dlq.topic when error.policy=dlq"):
    val errors = SapSourceConfig.validateCrossField(validProps(SapSourceConfig.DlqTopicConfig -> ""))
    errors.map(_._1) should contain(SapSourceConfig.DlqTopicConfig)

  test("allows empty dlq.topic when error.policy=skip or fail"):
    SapSourceConfig.validateCrossField(
      validProps(SapSourceConfig.ErrorPolicyConfig -> "skip", SapSourceConfig.DlqTopicConfig -> "")
    ) shouldBe empty
    SapSourceConfig.validateCrossField(
      validProps(SapSourceConfig.ErrorPolicyConfig -> "fail", SapSourceConfig.DlqTopicConfig -> "")
    ) shouldBe empty

  test("rejects duplicate and unknown SAP objects"):
    val dupErrors = SapSourceConfig.validateCrossField(
      validProps(SapSourceConfig.SapObjectsConfig -> "SALES_ORDER,sales_order")
    )
    dupErrors.map(_._1) should contain(SapSourceConfig.SapObjectsConfig)

    val badErrors = SapSourceConfig.validateCrossField(
      validProps(SapSourceConfig.SapObjectsConfig -> "UNKNOWN_OBJ")
    )
    badErrors.map(_._1) should contain(SapSourceConfig.SapObjectsConfig)

  test("rejects retry.max.backoff.ms smaller than retry.backoff.ms"):
    val errors = SapSourceConfig.validateCrossField(
      validProps(
        SapSourceConfig.RetryBackoffMsConfig -> "5000",
        SapSourceConfig.RetryMaxBackoffMsConfig -> "1000"
      )
    )
    errors.map(_._1) should contain(SapSourceConfig.RetryMaxBackoffMsConfig)

  test("rejects invalid Kafka topic names in prefix or DLQ topic"):
    val errors = SapSourceConfig.validateCrossField(
      validProps(
        SapSourceConfig.TopicPrefixConfig -> "bad topic!",
        SapSourceConfig.DlqTopicConfig -> "also/bad"
      )
    )
    errors.map(_._1) should contain allOf (SapSourceConfig.TopicPrefixConfig, SapSourceConfig.DlqTopicConfig)
