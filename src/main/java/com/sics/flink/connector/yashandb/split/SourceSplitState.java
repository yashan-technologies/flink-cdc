package com.sics.flink.connector.yashandb.split;

public abstract class SourceSplitState {
  protected final YashanDBSourceSplit split;

  public SourceSplitState(YashanDBSourceSplit split) {
    this.split = split;
  }

  /** Checks whether this split state is a snapshot split state. */
  public final boolean isSnapshotSplitState() {
    return getClass() == YashanDBSnapshotSplitState.class;
  }

  /** Checks whether this split state is a stream split state. */
  public final boolean isStreamSplitState() {
    return getClass() == YashanDBStreamSplitState.class;
  }

  /** Casts this split state into a {@link YashanDBSnapshotSplitState}. */
  public final YashanDBSnapshotSplitState asSnapshotSplitState() {
    return (YashanDBSnapshotSplitState) this;
  }

  /** Casts this split state into a {@link YashanDBStreamSplitState}. */
  public final YashanDBStreamSplitState asStreamSplitState() {
    return (YashanDBStreamSplitState) this;
  }

  /** Use the current split state to create a new SourceSplit. */
  public abstract YashanDBSourceSplit toSourceSplit();
}
