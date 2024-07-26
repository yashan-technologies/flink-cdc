package com.sics.flink.connector.yashandb.source.assigner;

import static com.sics.flink.connector.yashandb.source.assigner.AssignerStatus.isInitialAssigningFinished;
import static com.sics.flink.connector.yashandb.source.assigner.AssignerStatus.isNewlyAddedAssigningFinished;
import static com.sics.flink.connector.yashandb.source.assigner.AssignerStatus.isNewlyAddedAssigningSnapshotFinished;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.assigner.state.HybridPendingSplitsState;
import com.sics.flink.connector.yashandb.source.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.assigner.state.SnapshotPendingSplitsState;
import com.sics.flink.connector.yashandb.source.assigner.state.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamSplitTempConvert;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import com.sics.ystream.result.LogPosition;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.SystemChangeNumber;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 全量+增量混合分块分配器。 */
public class HybridSplitAssigner implements SplitAssigner {
  private static final Logger LOG = LoggerFactory.getLogger(HybridSplitAssigner.class);
  private static final String STREAM_SPLIT_ID = "stream-split";
  private SnapshotSplitAssigner snapshotSplitAssigner;
  private boolean isStreamSplitAssigned;
  private YashanDBSourceConfig sourceConfig;
  private YashanDBStreamSplit streamSplit;

  public HybridSplitAssigner(YashanDBSourceConfig sourceConfig, int currentParallelism) {
    snapshotSplitAssigner = new SnapshotSplitAssigner(sourceConfig, currentParallelism);
    this.sourceConfig = sourceConfig;
  }

  public HybridSplitAssigner(
      YashanDBSourceConfig sourceConfig,
      int currentParallelism,
      HybridPendingSplitsState checkpoint) {
    this.sourceConfig = sourceConfig;
    this.snapshotSplitAssigner =
        new SnapshotSplitAssigner(
            sourceConfig, currentParallelism, checkpoint.getSnapshotPendingSplitsState());
    this.isStreamSplitAssigned = checkpoint.getStreamPendingSplitsState().isStreamSplitAssigned();
    this.streamSplit =
        StreamSplitTempConvert.of(checkpoint.getStreamPendingSplitsState().getStreamSplit());
  }

  @Override
  public void open() throws SQLException {
    snapshotSplitAssigner.open();
  }

  @Override
  public void onFinishedSplits(Map<String, YashanDBSnapshotSplit> finishedSplitIds) {
    snapshotSplitAssigner.onFinishedSplits(finishedSplitIds);
  }

  @Override
  public Optional<SourceSplitBase> getNext() {
    // 新增表，暂不支持
    if (isNewlyAddedAssigningSnapshotFinished(getAssignerStatus())) {
      // do not assign split until the adding table process finished
      return Optional.empty();
    }
    if (snapshotSplitAssigner.noMoreSplits()) {
      if (isStreamSplitAssigned) {
        LOG.trace("No more splits for the SnapshotSplitAssigner. StreamSplit is already assigned.");
        return Optional.empty();
      } else if (isInitialAssigningFinished(snapshotSplitAssigner.getAssignerStatus())) {
        // we need to wait snapshot-assigner to be finished before
        // assigning the stream split. Otherwise, records emitted from stream split
        // might be out-of-order in terms of same primary key with snapshot splits.
        isStreamSplitAssigned = true;
        YashanDBStreamSplit streamSplit = createStreamSplit();
        LOG.trace("SnapshotSplitAssigner is finished: creating a new stream split {}", streamSplit);
        return Optional.of(streamSplit);
      } else if (isNewlyAddedAssigningFinished(snapshotSplitAssigner.getAssignerStatus())) {
        // 此阶段暂不支持
        // do not need to create stream split, but send event to wake up the binlog reader
        isStreamSplitAssigned = true;
        return Optional.empty();
      } else {
        // stream split is not ready by now
        LOG.trace(
            "Waiting for SnapshotSplitAssigner to be finished before assigning a new stream split.");
        return Optional.empty();
      }
    }
    return snapshotSplitAssigner.getNext();
  }

  @Override
  public List<YashanDBSnapshotSplit> getFinishedSplit() {
    return snapshotSplitAssigner.getFinishedSplit();
  }

  public YashanDBStreamSplit createStreamSplit() {
    StartupOptions startupOptions = sourceConfig.getStartupOptions();

    Position position;
    Long startScn = null;
    switch (startupOptions.startupMode) {
      case LATEST_OFFSET:
        try {
          startScn = YashanDBQueryUtils.displayCurrentScn(sourceConfig);
          position = new Position(new SystemChangeNumber(startScn), new LogPosition());
        } catch (FlinkException e) {
          LOG.error("query current scn error", e);
          throw new FlinkRuntimeException(e);
        }
        break;
      case INITIAL:
        position =
            new Position(
                new SystemChangeNumber(snapshotSplitAssigner.getStartScn2() + 1),
                new LogPosition());
        break;
      case EARLIEST_OFFSET:
        position = new Position(new SystemChangeNumber(0), new LogPosition());
        break;
      case TIMESTAMP:
      case SPECIFIC_OFFSETS:
      default:
        throw new IllegalStateException("Unsupported startup mode " + startupOptions.startupMode);
    }
    isStreamSplitAssigned = true;
    return new YashanDBStreamSplit(
        STREAM_SPLIT_ID,
        startScn,
        position,
        snapshotSplitAssigner.getTableSchemaMap(),
        snapshotSplitAssigner.getFinishedSplit());
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return snapshotSplitAssigner.waitingForFinishedSplits();
  }

  @Override
  public boolean noMoreSplits() {
    return snapshotSplitAssigner.noMoreSplits() && isStreamSplitAssigned;
  }

  @Override
  public void addSplits(Collection<SourceSplitBase> splits) {
    List<SourceSplitBase> snapshotSplits = new ArrayList<>();
    for (SourceSplitBase split : splits) {
      if (split.isSnapshotSplit()) {
        snapshotSplits.add(split);
      } else {
        // we don't store the split, but will re-create stream split later
        // TODO
        streamSplit = split.asStreamSplit();
      }
    }
    snapshotSplitAssigner.addSplits(snapshotSplits);
  }

  @Override
  public PendingSplitsState snapshotState(long checkpointId) {
    return new HybridPendingSplitsState(
        (SnapshotPendingSplitsState) snapshotSplitAssigner.snapshotState(checkpointId),
        new StreamPendingSplitsState(
            isStreamSplitAssigned, StreamSplitTempConvert.of(streamSplit)));
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    snapshotSplitAssigner.notifyCheckpointComplete(checkpointId);
  }

  @Override
  public AssignerStatus getAssignerStatus() {
    return snapshotSplitAssigner.getAssignerStatus();
  }

  @Override
  public void startAssignNewlyAddedTables() {
    snapshotSplitAssigner.startAssignNewlyAddedTables();
  }

  @Override
  public void onStreamSplitUpdated() {
    snapshotSplitAssigner.onStreamSplitUpdated();
  }

  @Override
  public void close() throws SQLException {
    snapshotSplitAssigner.close();
  }
}
