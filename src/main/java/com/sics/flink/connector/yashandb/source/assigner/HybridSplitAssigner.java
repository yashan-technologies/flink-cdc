package com.sics.flink.connector.yashandb.source.assigner;

import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import java.util.Collection;
import java.util.Optional;

/** 全量+增量混合分块分配器。 */
public class HybridSplitAssigner implements SplitAssigner {

  private SnapshotSplitAssigner snapshotSplitAssigner;

  @Override
  public void open() {}

  @Override
  public Optional<SourceSplitBase> getNext() {
    return Optional.empty();
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return false;
  }

  @Override
  public boolean noMoreSplits() {
    return false;
  }

  @Override
  public void addSplits(Collection<SourceSplitBase> splits) {}

  @Override
  public StreamPendingSplitsState snapshotState(long checkpointId) {
    return null;
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {}

  @Override
  public AssignerStatus getAssignerStatus() {
    return null;
  }

  @Override
  public void startAssignNewlyAddedTables() {}

  @Override
  public void onStreamSplitUpdated() {}

  @Override
  public void close() {}
}
