package com.sics.flink.connector.yashandb.source.assigner;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.assigner.splitter.YashanDBChunkSplitter;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SnapshotSplitAssigner implements SplitAssigner {

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotSplitAssigner.class);
  private YashanDBChunkSplitter chunkSplitter;
  private YashanDBSourceConfig sourceConfig;

  public SnapshotSplitAssigner(YashanDBSourceConfig sourceConfig) {
    this.sourceConfig = sourceConfig;
  }

  @Override
  public void open() {
    chunkSplitter = new YashanDBChunkSplitter();
    List<String> tableList = sourceConfig.getTableList();
  }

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
