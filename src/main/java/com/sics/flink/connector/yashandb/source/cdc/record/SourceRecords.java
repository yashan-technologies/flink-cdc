package com.sics.flink.connector.yashandb.source.cdc.record;

import java.util.Collections;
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
    return new SourceRecords(Collections.singletonList(record));
  }
}
