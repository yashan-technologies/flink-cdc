package com.sics.flink.connector.yashandb.source.cdc.record;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public final class SourceRecords {

  private final List<SourceRecord> sourceRecords;

  public SourceRecords(List<SourceRecord> sourceRecords) {
    this.sourceRecords = sourceRecords;
  }

  public List<SourceRecord> getSourceRecordList() {
    return sourceRecords;
  }

  public Iterator<SourceRecord> iterator() {
    return sourceRecords.iterator();
  }

  public static SourceRecords fromSingleRecord(SourceRecord record) {
    final List<SourceRecord> records = new ArrayList<>();
    records.add(record);
    return new SourceRecords(records);
  }
}
