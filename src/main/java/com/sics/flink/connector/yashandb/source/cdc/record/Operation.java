package com.sics.flink.connector.yashandb.source.cdc.record;

public enum Operation {
  METADATA(0),
  DDL(1),
  DML_U(2),
  DML_I(3),
  DML_D(4),
  CHUNK(5),
  XACT(6);

  private final int code;

  Operation(int code) {
    this.code = code;
  }

  public int getCode() {
    return code;
  }
}
