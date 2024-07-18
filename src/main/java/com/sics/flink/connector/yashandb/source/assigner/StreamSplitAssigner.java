package com.sics.flink.connector.yashandb.source.assigner;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.YashanDBSourceSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBUtils;
import java.util.Collection;
import java.util.HashMap;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StreamSplitAssigner implements SplitAssigner {

  private static final Logger LOG = LoggerFactory.getLogger(StreamSplitAssigner.class);
  private static final String STREAM_SPLIT_ID = "stream-split";

  private final YashanDBSourceConfig sourceConfig;

  private boolean isStreamSplitAssigned;

  private final YashandbDialect dialect;
  //    private final OffsetFactory offsetFactory;

  public StreamSplitAssigner(YashanDBSourceConfig sourceConfig, YashandbDialect dialect) {
    this(sourceConfig, false, dialect);
  }

  public StreamSplitAssigner(
      YashanDBSourceConfig sourceConfig,
      StreamPendingSplitsState checkpoint,
      YashandbDialect dialect) {
    this(sourceConfig, checkpoint.isStreamSplitAssigned(), dialect);
  }

  private StreamSplitAssigner(
      YashanDBSourceConfig sourceConfig, boolean isStreamSplitAssigned, YashandbDialect dialect) {
    this.sourceConfig = sourceConfig;
    this.isStreamSplitAssigned = isStreamSplitAssigned;
    this.dialect = dialect;
  }

  @Override
  public void open() {}

  @Override
  public Optional<YashanDBSourceSplit> getNext() {
    if (isStreamSplitAssigned) {
      return Optional.empty();
    } else {
      isStreamSplitAssigned = true;
      return Optional.of(createStreamSplit());
    }
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return false;
  }

  //    @Override
  //    public List<FinishedSnapshotSplitInfo> getFinishedSplitInfos() {
  //        return Collections.EMPTY_LIST;
  //    }

  //    @Override
  //    public void onFinishedSplits(Map<String, Offset> splitFinishedOffsets) {
  //        // do nothing
  //    }

  @Override
  public StreamPendingSplitsState snapshotState(long checkpointId) {
    return new StreamPendingSplitsState(isStreamSplitAssigned);
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    // nothing to do
  }

  @Override
  public AssignerStatus getAssignerStatus() {
    return AssignerStatus.INITIAL_ASSIGNING_FINISHED;
  }

  @Override
  public void startAssignNewlyAddedTables() {}

  @Override
  public void onStreamSplitUpdated() {}

  @Override
  public boolean noMoreSplits() {
    return isStreamSplitAssigned;
  }

  @Override
  public void addSplits(Collection<YashanDBSourceSplit> splits) {
    isStreamSplitAssigned = false;
  }

  @Override
  public void close() {}

  // ------------------------------------------------------------------------------------------

  public YashanDBStreamSplit createStreamSplit() {
    StartupOptions startupOptions = sourceConfig.getStartupOptions();

    String startingOffset;
    switch (startupOptions.startupMode) {
      case LATEST_OFFSET:
        startingOffset = YashanDBUtils.displayCurrentScn(sourceConfig);
        break;
      case EARLIEST_OFFSET:
        startingOffset = "0";
        break;
      case TIMESTAMP:
      case SPECIFIC_OFFSETS:
      default:
        throw new IllegalStateException("Unsupported startup mode " + startupOptions.startupMode);
    }

    return new YashanDBStreamSplit(STREAM_SPLIT_ID, startingOffset, new HashMap<>());
  }
}
