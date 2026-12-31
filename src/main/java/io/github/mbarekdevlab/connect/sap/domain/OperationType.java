package io.github.mbarekdevlab.connect.sap.domain;

public enum OperationType {
  CREATE("C"),
  UPDATE("U"),
  DELETE("D");

  private final String code;

  OperationType(String code) {
    this.code = code;
  }

  public String code() {
    return code;
  }
}
