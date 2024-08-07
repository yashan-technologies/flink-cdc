package com.sics.flink.connector.yashandb.source.cdc.record;

@Deprecated
public class DataChangeEvent {

  private final SourceRecord record;

  public DataChangeEvent(SourceRecord record) {
    this.record = record;
  }

  public SourceRecord getRecord() {
    return record;
  }

  @Override
  public String toString() {
    return "DataChangeEvent [record=" + record + "]";
  }
}
