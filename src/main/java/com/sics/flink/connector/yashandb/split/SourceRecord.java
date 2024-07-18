package com.sics.flink.connector.yashandb.split;

import com.sics.ystream.metadata.TableId;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;

public class SourceRecord {
  private TableId tableId;
  private String scn;

  private boolean isDataChangeEvent = true;
  private YstreamLcrInterface ystreamLcr;
  private TableMetadata tableMetadata;

  public SourceRecord(YstreamLcrInterface ystreamLcr, TableMetadata tableMetadata) {
    this.ystreamLcr = ystreamLcr;
    this.tableMetadata = tableMetadata;
  }

  public TableId getTableId() {
    return tableId;
  }

  public String getScn() {
    return scn;
  }

  public boolean isDataChangeEvent() {
    return isDataChangeEvent;
  }

  public YstreamLcrInterface getYstreamLcr() {
    return ystreamLcr;
  }

  public TableMetadata getTableMetadata() {
    return tableMetadata;
  }
}
