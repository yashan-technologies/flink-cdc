package com.sics.flink.connector.yashandb.source.cdc.event;

import java.util.List;
import org.apache.flink.api.connector.source.SourceEvent;

public class FinishedSnapshotSplitsAckEvent implements SourceEvent {

  private static final long serialVersionUID = 1L;

  private final List<String> finishedSplits;

  public FinishedSnapshotSplitsAckEvent(List<String> finishedSplits) {
    this.finishedSplits = finishedSplits;
  }

  public List<String> getFinishedSplits() {
    return finishedSplits;
  }

  @Override
  public String toString() {
    return "FinishedSnapshotSplitsAckEvent{" + "finishedSplits=" + finishedSplits + '}';
  }
}
