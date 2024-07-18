package com.sics.flink.connector.yashandb.constant;

public enum StartupMode {
  INITIAL,

  EARLIEST_OFFSET,

  LATEST_OFFSET,

  SPECIFIC_OFFSETS,

  TIMESTAMP,
  SNAPSHOT
}
