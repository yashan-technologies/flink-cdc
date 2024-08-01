package com.sics.flink.connector.yashandb.source.cdc.event;

import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.XactType;
import org.apache.flink.table.data.RowData;

public class YstreamEvent {
  private LcrType lcrType;
  private RowData rowData;
  private int transactionId;
  private XactType xactType;

  public YstreamEvent(LcrType lcrType, int transactionId, RowData rowData) {
    this.lcrType = lcrType;
    this.rowData = rowData;
    this.transactionId = transactionId;
  }

  public YstreamEvent(LcrType lcrType, int transactionId, XactType xactType) {
    this.lcrType = lcrType;
    this.transactionId = transactionId;
    this.xactType = xactType;
  }

  public LcrType getLcrType() {
    return lcrType;
  }

  public RowData getRowData() {
    return rowData;
  }

  public int getTransactionId() {
    return transactionId;
  }

  public XactType getXactType() {
    return xactType;
  }
}
