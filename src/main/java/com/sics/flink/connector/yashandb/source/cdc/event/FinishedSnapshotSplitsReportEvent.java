package com.sics.flink.connector.yashandb.source.cdc.event;

import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import java.util.Map;
import org.apache.flink.api.connector.source.SourceEvent;

public class FinishedSnapshotSplitsReportEvent implements SourceEvent {

  private static final long serialVersionUID = 1L;

  private final Map<String, YashanDBSnapshotSplit> finishedOffsets;

  public FinishedSnapshotSplitsReportEvent(Map<String, YashanDBSnapshotSplit> finishedOffsets) {
    this.finishedOffsets = finishedOffsets;
  }

  public Map<String, YashanDBSnapshotSplit> getFinishedOffsets() {
    return finishedOffsets;
  }

  @Override
  public String toString() {
    return "FinishedSnapshotSplitsReportEvent{" + "finishedOffsets=" + finishedOffsets + '}';
  }
}
