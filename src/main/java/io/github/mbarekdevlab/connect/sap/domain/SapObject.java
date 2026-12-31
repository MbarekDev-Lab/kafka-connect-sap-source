package io.github.mbarekdevlab.connect.sap.domain;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Logical SAP business objects supported by the source connector.
 *
 * <p>Maps each logical name to its canonical SAP table / IDoc message type so
 * downstream BI consumers and topic routing stay decoupled from raw RFC names.
 */
public enum SapObject {
  SALES_ORDER("SALES_ORDER", "VBAK", "ORDERS05", "sales-orders"),
  BUSINESS_PARTNER("BUSINESS_PARTNER", "BUT000", "DEBMAS07", "business-partners"),
  MATERIAL("MATERIAL", "MARA", "MATMAS05", "materials");

  private final String code;
  private final String sapTable;
  private final String idocType;
  private final String defaultTopicSuffix;

  public static final List<String> ALL_CODES =
      Arrays.stream(values()).map(SapObject::code).toList();

  SapObject(String code, String sapTable, String idocType, String defaultTopicSuffix) {
    this.code = code;
    this.sapTable = sapTable;
    this.idocType = idocType;
    this.defaultTopicSuffix = defaultTopicSuffix;
  }

  public String code() {
    return code;
  }

  public String sapTable() {
    return sapTable;
  }

  public String idocType() {
    return idocType;
  }

  public String defaultTopicSuffix() {
    return defaultTopicSuffix;
  }

  public static Optional<SapObject> findByCode(String raw) {
    String normalized = raw == null ? "" : raw.trim().toUpperCase(Locale.ROOT);
    return Arrays.stream(values()).filter(obj -> obj.code.equals(normalized)).findFirst();
  }

  public static SapObject fromCodeOrThrow(String raw) {
    return findByCode(raw).orElseThrow(() -> new IllegalArgumentException(unsupportedMessage(raw)));
  }

  public static String unsupportedMessage(String raw) {
    String allowed = Arrays.stream(values()).map(SapObject::code).collect(Collectors.joining(", "));
    return "Unsupported SAP object '" + raw + "'. Allowed values: " + allowed;
  }
}
