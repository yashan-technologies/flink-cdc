package com.sics.flink.connector.yashandb.source.cdc.record;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.ystream.result.Position;

public class SourceRecord {
  private TableId tableId;

  private final boolean isDataChangeEvent = true;
  private final TableSchema tableSchema;

  private final Operation op;
  private final Position position;
  private final ChangeEvent changeEvent;

  public SourceRecord(
      TableId tableId,
      TableSchema tableSchema,
      Operation op,
      Position position,
      ChangeEvent changeEvent) {
    this.tableId = tableId;
    this.tableSchema = tableSchema;
    this.op = op;
    this.position = position;
    this.changeEvent = changeEvent;
  }

  public TableId getTableId() {
    return tableId;
  }

  public boolean isDataChangeEvent() {
    return isDataChangeEvent;
  }

  public TableSchema getTableSchema() {
    return tableSchema;
  }

  public Operation getOp() {
    return op;
  }

  public Position getPosition() {
    return position;
  }

  public ChangeEvent getChangeEvent() {
    return changeEvent;
  }

  @Override
  public String toString() {
    return "SourceRecord{"
        + "tableId="
        + tableId
        + ", isDataChangeEvent="
        + isDataChangeEvent
        + ", tableSchema="
        + tableSchema
        + ", op="
        + op
        + ", position="
        + position
        + ", changeEvent="
        + changeEvent
        + '}';
  }
}
