package com.sics.flink.connector.yashandb.split;

import org.apache.flink.api.connector.source.SourceSplit;

public class YashanDBSourceSplit implements SourceSplit {

  protected final String splitId;

  public YashanDBSourceSplit(String splitId) {
    this.splitId = splitId;
  }

  @Override
  public String splitId() {
    return splitId;
  }

  public final YashanDBSnapshotSplit asSnapshotSplit() {
    return (YashanDBSnapshotSplit) this;
  }

  public final YashanDBStreamSplit asStreamSplit() {
    return (YashanDBStreamSplit) this;
  }

  public final boolean isSnapshotSplit() {
    return getClass() == YashanDBSnapshotSplit.class;
  }

  /** Checks whether this split is a stream split. */
  public final boolean isStreamSplit() {
    return getClass() == YashanDBStreamSplit.class;
  }
}
