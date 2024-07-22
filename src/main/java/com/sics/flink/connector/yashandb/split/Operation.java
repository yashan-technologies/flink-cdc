package com.sics.flink.connector.yashandb.split;

import com.sics.ystream.result.DmlType;

public enum Operation {
  METADATA(0),
  DDL(1),
  DML_U(2),
  DML_I(3),
  DML_D(4),
  CHUNK(5),
  XACT(6);

  private final int code;

  private Operation(int code) {
    this.code = code;
  }

  public int getCode() {
    return code;
  }
}
