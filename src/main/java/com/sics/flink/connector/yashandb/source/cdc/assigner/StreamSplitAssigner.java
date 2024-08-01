package com.sics.flink.connector.yashandb.source.cdc.assigner;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.StreamSplitTempConvert;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import com.sics.ystream.result.LogPosition;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.SystemChangeNumber;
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
  private YashanDBStreamSplit streamSplit;

  public StreamSplitAssigner(YashanDBSourceConfig sourceConfig) {
    this(sourceConfig, false);
  }

  public StreamSplitAssigner(
      YashanDBSourceConfig sourceConfig, StreamPendingSplitsState checkpoint) {
    this(sourceConfig, checkpoint.isStreamSplitAssigned());
  }

  private StreamSplitAssigner(YashanDBSourceConfig sourceConfig, boolean isStreamSplitAssigned) {
    this.sourceConfig = sourceConfig;
    this.isStreamSplitAssigned = isStreamSplitAssigned;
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
      streamSplit = createStreamSplit();
      return Optional.of(streamSplit);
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
  public void onFinishedSplits(Map<String, YashanDBSnapshotSplit> splitBaseMap) {}

  @Override
  public PendingSplitsState snapshotState(long checkpointId) {
    return new StreamPendingSplitsState(
        isStreamSplitAssigned, StreamSplitTempConvert.of(streamSplit));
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
    streamSplit = splits.stream().findFirst().get().asStreamSplit();
  }

  @Override
  public void close() {}

  // ------------------------------------------------------------------------------------------

  public YashanDBStreamSplit createStreamSplit() {
    StartupOptions startupOptions = sourceConfig.getStartupOptions();

    Long startScn;
    switch (startupOptions.startupMode) {
      case LATEST_OFFSET:
        try {
          startScn = YashanDBQueryUtils.displayCurrentScn(sourceConfig);
        } catch (FlinkException e) {
          LOG.error("query current scn error", e);
          throw new FlinkRuntimeException(e);
        }
        break;
      case EARLIEST_OFFSET:
        startScn = 0L;
        break;
      case TIMESTAMP:
      case SPECIFIC_OFFSETS:
      default:
        throw new IllegalStateException("Unsupported startup mode " + startupOptions.startupMode);
    }
    streamSplit =
        new YashanDBStreamSplit(
            STREAM_SPLIT_ID,
            startScn,
            new Position(new SystemChangeNumber(startScn + 1), new LogPosition((byte) 0, 0, 0, 0)),
            null,
            null,
            new ArrayList<>());
    return streamSplit;
  }
}
