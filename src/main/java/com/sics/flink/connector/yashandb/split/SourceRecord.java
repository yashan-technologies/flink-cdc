package com.sics.flink.connector.yashandb.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.record.ChangeEvent;
import com.sics.ystream.result.Position;

public class SourceRecord {
  private TableId tableId;

  private final boolean isDataChangeEvent = true;
  private TableSchema tableSchema;

  private Operation op;
  private Position position;
  private ChangeEvent changeEvent;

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
