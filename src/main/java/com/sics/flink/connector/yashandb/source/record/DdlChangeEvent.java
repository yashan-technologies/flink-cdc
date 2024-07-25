package com.sics.flink.connector.yashandb.source.record;

import com.sics.flink.connector.yashandb.split.Operation;
import com.sics.ystream.metadata.TableId;
import com.sics.ystream.result.DdlType;
import com.sics.ystream.result.ObjectType;
import com.sics.ystream.result.SystemChangeNumber;
import com.sics.ystream.result.YstreamMetadata;

public class DdlChangeEvent implements ChangeEvent {
  private final TableId tableId;
  private final TableId oldTableId;
  private final boolean isRecover;
  private final int transactionId;
  private final DdlType ddlType;
  private final ObjectType objectType;
  private final long ssn;
  private final SystemChangeNumber currentScn;
  private final String ddlText;
  private final YstreamMetadata ystreamMetadata;

  public DdlChangeEvent(
      TableId tableId,
      TableId oldTableId,
      boolean isRecover,
      int transactionId,
      DdlType ddlType,
      ObjectType objectType,
      long ssn,
      SystemChangeNumber currentScn,
      String ddlText,
      YstreamMetadata ystreamMetadata) {
    this.tableId = tableId;
    this.oldTableId = oldTableId;
    this.isRecover = isRecover;
    this.transactionId = transactionId;
    this.ddlType = ddlType;
    this.objectType = objectType;
    this.ssn = ssn;
    this.currentScn = currentScn;
    this.ddlText = ddlText;
    this.ystreamMetadata = ystreamMetadata;
  }

  public TableId getTableId() {
    return tableId;
  }

  public TableId getOldTableId() {
    return oldTableId;
  }

  public boolean isRecover() {
    return isRecover;
  }

  public int getTransactionId() {
    return transactionId;
  }

  public DdlType getDdlType() {
    return ddlType;
  }

  public ObjectType getObjectType() {
    return objectType;
  }

  public long getSsn() {
    return ssn;
  }

  public SystemChangeNumber getCurrentScn() {
    return currentScn;
  }

  public String getDdlText() {
    return ddlText;
  }

  public YstreamMetadata getYstreamMetadata() {
    return ystreamMetadata;
  }

  @Override
  public Operation getOp() {
    return Operation.DDL;
  }

  @Override
  public String toString() {
    return "DdlChangeEvent{"
        + "tableId="
        + tableId
        + ", oldTableId="
        + oldTableId
        + ", isRecover="
        + isRecover
        + ", transactionId="
        + transactionId
        + ", ddlType="
        + ddlType
        + ", objectType="
        + objectType
        + ", ssn="
        + ssn
        + ", currentScn="
        + currentScn
        + ", ddlText='"
        + ddlText
        + '\''
        + ", ystreamMetadata="
        + ystreamMetadata
        + '}';
  }
}
