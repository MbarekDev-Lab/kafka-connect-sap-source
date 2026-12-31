package io.github.mbarekdevlab.connect.sap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.mbarekdevlab.connect.sap.config.ErrorPolicy;
import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public final class SapSourceConfigTest {

  private static HashMap<String, String> validProps(Map<String, String> overrides) {
    HashMap<String, String> map = new HashMap<>();
    map.put(SapSourceConfig.SAP_SYSTEM_ID_CONFIG, "DEV");
    map.put(SapSourceConfig.SAP_CLIENT_CONFIG, "100");
    map.put(SapSourceConfig.SAP_OBJECTS_CONFIG, "SALES_ORDER,MATERIAL");
    map.put(SapSourceConfig.TOPIC_PREFIX_CONFIG, "sap.dev");
    map.put(SapSourceConfig.ERROR_POLICY_CONFIG, "dlq");
    map.put(SapSourceConfig.DLQ_TOPIC_CONFIG, "sap.dev.dlq");
    map.put(SapSourceConfig.SAP_PASSWORD_CONFIG, "super-secret");
    map.putAll(overrides);
    return map;
  }

  @Test
  void parsesValidConfigurationAndMasksPassword() {
    SapSourceConfig cfg = new SapSourceConfig(validProps(Map.of()));
    assertEquals("DEV", cfg.sapSystemId());
    assertEquals(List.of(SapObject.SALES_ORDER, SapObject.MATERIAL), cfg.sapObjects());
    assertEquals(ErrorPolicy.DLQ, cfg.errorPolicy());
    assertEquals("sap.dev.sales-orders", cfg.topicFor(SapObject.SALES_ORDER));
    assertEquals("sap.dev.materials", cfg.topicFor(SapObject.MATERIAL));
    assertFalse(cfg.sapPassword().toString().contains("super-secret"));
    assertEquals("super-secret", cfg.sapPassword().value());
  }

  @Test
  void crossFieldValidationPassesForValidConfiguration() {
    assertTrue(SapSourceConfig.validateCrossField(validProps(Map.of())).isEmpty());
  }

  @Test
  void requiresDlqTopicWhenErrorPolicyDlq() {
    List<Map.Entry<String, String>> errors =
        SapSourceConfig.validateCrossField(validProps(Map.of(SapSourceConfig.DLQ_TOPIC_CONFIG, "")));
    assertTrue(
        errors.stream().map(Map.Entry::getKey).anyMatch(SapSourceConfig.DLQ_TOPIC_CONFIG::equals));
  }

  @Test
  void allowsEmptyDlqTopicWhenErrorPolicySkipOrFail() {
    assertTrue(
        SapSourceConfig.validateCrossField(
                validProps(
                    Map.of(
                        SapSourceConfig.ERROR_POLICY_CONFIG, "skip",
                        SapSourceConfig.DLQ_TOPIC_CONFIG, "")))
            .isEmpty());
    assertTrue(
        SapSourceConfig.validateCrossField(
                validProps(
                    Map.of(
                        SapSourceConfig.ERROR_POLICY_CONFIG, "fail",
                        SapSourceConfig.DLQ_TOPIC_CONFIG, "")))
            .isEmpty());
  }

  @Test
  void rejectsDuplicateAndUnknownSapObjects() {
    List<Map.Entry<String, String>> dupErrors =
        SapSourceConfig.validateCrossField(
            validProps(Map.of(SapSourceConfig.SAP_OBJECTS_CONFIG, "SALES_ORDER,sales_order")));
    assertTrue(
        dupErrors.stream()
            .map(Map.Entry::getKey)
            .anyMatch(SapSourceConfig.SAP_OBJECTS_CONFIG::equals));

    List<Map.Entry<String, String>> badErrors =
        SapSourceConfig.validateCrossField(
            validProps(Map.of(SapSourceConfig.SAP_OBJECTS_CONFIG, "UNKNOWN_OBJ")));
    assertTrue(
        badErrors.stream()
            .map(Map.Entry::getKey)
            .anyMatch(SapSourceConfig.SAP_OBJECTS_CONFIG::equals));
  }

  @Test
  void rejectsRetryMaxBackoffSmallerThanRetryBackoff() {
    List<Map.Entry<String, String>> errors =
        SapSourceConfig.validateCrossField(
            validProps(
                Map.of(
                    SapSourceConfig.RETRY_BACKOFF_MS_CONFIG, "5000",
                    SapSourceConfig.RETRY_MAX_BACKOFF_MS_CONFIG, "1000")));
    assertTrue(
        errors.stream()
            .map(Map.Entry::getKey)
            .anyMatch(SapSourceConfig.RETRY_MAX_BACKOFF_MS_CONFIG::equals));
  }

  @Test
  void rejectsInvalidKafkaTopicNamesInPrefixOrDlqTopic() {
    List<Map.Entry<String, String>> errors =
        SapSourceConfig.validateCrossField(
            validProps(
                Map.of(
                    SapSourceConfig.TOPIC_PREFIX_CONFIG, "bad topic!",
                    SapSourceConfig.DLQ_TOPIC_CONFIG, "also/bad")));
    List<String> keys = errors.stream().map(Map.Entry::getKey).toList();
    assertTrue(keys.contains(SapSourceConfig.TOPIC_PREFIX_CONFIG));
    assertTrue(keys.contains(SapSourceConfig.DLQ_TOPIC_CONFIG));
  }
}
