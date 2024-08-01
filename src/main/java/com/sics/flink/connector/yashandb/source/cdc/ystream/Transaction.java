package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import java.util.ArrayList;
import java.util.List;

public class Transaction {
  private final String transactionId;

  private int numberOfEvents;
  private List<SourceRecord> events;

  private long scn;

  public Transaction(String transactionId, long scn) {
    this.transactionId = transactionId;
    this.scn = scn;
    this.events = new ArrayList<>();
  }

  public String getTransactionId() {
    return transactionId;
  }

  public int getNumberOfEvents() {
    return numberOfEvents;
  }

  public List<SourceRecord> getEvents() {
    return events;
  }

  public long getScn() {
    return scn;
  }
}
