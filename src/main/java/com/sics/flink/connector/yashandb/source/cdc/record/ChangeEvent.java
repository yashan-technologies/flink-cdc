package com.sics.flink.connector.yashandb.source.cdc.record;

public interface ChangeEvent {
  Operation getOp();
}
