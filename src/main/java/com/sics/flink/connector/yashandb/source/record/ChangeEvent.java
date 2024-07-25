package com.sics.flink.connector.yashandb.source.record;

public interface ChangeEvent {
  Operation getOp();
}
