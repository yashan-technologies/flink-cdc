package com.sics.flink.connector.yashandb.source.assigner;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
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
  public Optional<SourceSplitBase> getNext() {
    if (isStreamSplitAssigned) {
      System.out.println("无 stream split");
      return Optional.empty();
    } else {
      isStreamSplitAssigned = true;
      System.out.println("发派stream split");
      return Optional.of(createStreamSplit());
    }
  }

  @Override
  public List<YashanDBSnapshotSplit> getFinishedSplit() {
    return new ArrayList<>();
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return false;
  }

  @Override
  public void onSplitFinished(Map<String, YashanDBSnapshotSplit> splitBaseMap) {}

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
  public void addSplits(Collection<SourceSplitBase> splits) {
    // 故障后需要存储splits. 是否重最新的起始点开始？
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
        try {
          startingOffset = YashanDBQueryUtils.displayCurrentScn(sourceConfig);
        } catch (FlinkException e) {
          LOG.error("query current scn error", e);
          throw new FlinkRuntimeException(e);
        }
        break;
      case EARLIEST_OFFSET:
        startingOffset = "0";
        break;
      case TIMESTAMP:
      case SPECIFIC_OFFSETS:
      default:
        throw new IllegalStateException("Unsupported startup mode " + startupOptions.startupMode);
    }

    return new YashanDBStreamSplit(STREAM_SPLIT_ID, startingOffset, null, new ArrayList<>());
  }
}
