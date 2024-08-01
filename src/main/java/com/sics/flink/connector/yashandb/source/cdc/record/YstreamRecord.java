package com.sics.flink.connector.yashandb.source.cdc.record;

import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;

public class YstreamRecord {
  private final YstreamLcrInterface ystreamLcrInterface;
  private final TableMetadata tableMetadata;

  public YstreamRecord(YstreamLcrInterface ystreamLcrInterface, TableMetadata tableMetadata) {
    this.ystreamLcrInterface = ystreamLcrInterface;
    this.tableMetadata = tableMetadata;
  }

  public YstreamLcrInterface getYstreamLcrInterface() {
    return ystreamLcrInterface;
  }

  public TableMetadata getTableMetadata() {
    return tableMetadata;
  }
}
