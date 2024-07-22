package com.sics.flink.connector.yashandb.source.record;

import com.sics.flink.connector.yashandb.split.Operation;

public interface ChangeEvent {
  Operation getOp();
}
