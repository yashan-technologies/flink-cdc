package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsAckEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsReportEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.LatestFinishedSplitsNumberEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.LatestFinishedSplitsNumberRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitMetaEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitUpdateAckEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitUpdateRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.reader.IncrementalSourceReaderContext;
import com.sics.flink.connector.yashandb.source.cdc.reader.IncrementalSourceSplitReader;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitState;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplitState;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplitState;
import com.sics.ystream.result.Position;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.SourceReaderBase;
import org.apache.flink.connector.base.source.reader.fetcher.SingleThreadFetcherManager;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBSourceReader<T, C extends YashanDBSourceConfig>
    extends SourceReaderBase<SourceRecords, T, SourceSplitBase, SourceSplitState> {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBSourceReader.class);
  public static final String STREAM_SPLIT_ID = "stream-split";
  /**
   * Snapshot spit which is read finished, but not notify and receive ack event from enumerator to
   * update snapshot splits information (such as high_watermark). 已经完成的，但是未收到scn的。
   */
  private final Map<String, YashanDBSnapshotSplit> finishedUnackedSplits;

  private final int subtaskId;

  private YashanDBSourceConfig sourceConfig;

  /**
   * Stream
   * split在split阅读器中暂停读取并等待枚举器中的LatestFinishedSplitsNumberEvent，稍后将添加Spilt并变为未完成的StreamSplits。
   */
  protected volatile YashanDBStreamSplit suspendedStreamSplit;

  private IncrementalSourceReaderContext incrementalSourceReaderContext;

  /**
   * Stream split which lack and wait for snapshot splits information from enumerator, will addSplit
   * and add back to split reader if snapshot split information is enough.
   */
  protected final Map<String, YashanDBStreamSplit> uncompletedStreamSplits;

  protected Position previousPosition;

  private final Supplier<IncrementalSourceSplitReader<C>> splitReaderSupplier;

  public YashanDBSourceReader(
      FutureCompletingBlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
      Supplier<IncrementalSourceSplitReader<C>> splitFetcherManager,
      RecordEmitter<SourceRecords, T, SourceSplitState> recordEmitter,
      Configuration config,
      YashanDBSourceConfig sourceConfig,
      IncrementalSourceReaderContext context) {
    super(
        elementsQueue,
        new SingleThreadFetcherManager(elementsQueue, splitFetcherManager),
        recordEmitter,
        config,
        context.getSourceReaderContext());
    this.finishedUnackedSplits = new HashMap<>();
    this.uncompletedStreamSplits = new HashMap<>();
    this.subtaskId = context.getSourceReaderContext().getIndexOfSubtask();
    this.incrementalSourceReaderContext = context;
    this.sourceConfig = sourceConfig;
    this.splitReaderSupplier = splitFetcherManager;
  }

  @Override
  public void close() throws Exception {
    LOG.info("YashanDBSourceReader {} starting to close", subtaskId);
    // Set context isRunning to false to unblock any blocking operations
    // This is critical for stopping the Ystream read task
    incrementalSourceReaderContext.setRunning(false);
    // Note: The split reader will be closed by the parent class SourceReaderBase
    // via the SingleThreadFetcherManager, so we don't need to manually close it here
    super.close();
    LOG.info("YashanDBSourceReader {} closed successfully", subtaskId);
  }

  @Override
  public void start() {
    if (this.getNumberOfCurrentlyAssignedSplits() == 0) {
      this.context.sendSplitRequest();
    }
  }

  @Override
  protected void onSplitFinished(Map<String, SourceSplitState> finishedSplitIds) {
    // 在回调过程中对完成的分片进行处理。
    boolean requestNextSplit = true;
    if (isNewlyAddedTableSplitAndStreamSplit(finishedSplitIds)) {
      requestNextSplit = false;
      // 移出该split
      SourceSplitState streamSplitState = finishedSplitIds.remove(STREAM_SPLIT_ID);

      // 标记读已经结束，但是没收到回调通知的
      finishedSplitIds
          .values()
          .forEach(
              newAddedSplitState ->
                  finishedUnackedSplits.put(
                      newAddedSplitState.toSourceSplit().splitId(),
                      newAddedSplitState.asSnapshotSplitState().toSourceSplit()));
      Preconditions.checkState(finishedSplitIds.values().size() == 1);
      LOG.info(
          "Source reader {} finished stream split and snapshot split {}",
          subtaskId,
          finishedSplitIds.values().iterator().next().toSourceSplit().splitId());
      this.addSplits(Collections.singletonList(streamSplitState.toSourceSplit()));

    } else {
      LOG.info("split {} has finished", finishedSplitIds);
      // 全量已经完成的分块
      if (finishedSplitIds.size() != 1) {
        throw new IllegalStateException();
      }
      for (SourceSplitState splitState : finishedSplitIds.values()) {
        SourceSplitBase sourceSplit = splitState.toSourceSplit();
        // 如果是流式分块
        if (sourceSplit.isStreamSplit()) {
          // 有两种可能对于完成流式：
          // 第一种：流读取器已经被枚举器暂停，因为新表已经被完成读取快照，
          // 在这种情况下，增量SourceReaderContext.isStreamSplitReaderSuspended（）为真，需要请求最新完成的split number.
          // 第二种：流读取器达到分割的结束偏移量。在这种情况下，我们什么都不需要做。
          // 判断流式读取是否暂停，如果暂停，先缓存split,并发送source event 给 source 协调器，无需请求下一个splt
          if (incrementalSourceReaderContext.isStreamSplitReaderSuspended()) {
            suspendedStreamSplit = toSuspendedStreamSplit(sourceSplit.asStreamSplit());
            LOG.info(
                "Source reader {} suspended stream split reader success after the newly added table process, current offset {}",
                subtaskId,
                suspendedStreamSplit.getStartScn1());
            context.sendSourceEventToCoordinator(new LatestFinishedSplitsNumberRequestEvent());
            // do not request next split when the reader is suspended
            requestNextSplit = false;
          }
        } else {
          finishedUnackedSplits.put(sourceSplit.splitId(), sourceSplit.asSnapshotSplit());
        }
      }
      reportFinishedSnapshotSplitsIfNeed();
    }
    if (requestNextSplit) {
      context.sendSplitRequest();
    }
  }

  public static YashanDBStreamSplit toSuspendedStreamSplit(YashanDBStreamSplit normalStreamSplit) {
    return new YashanDBStreamSplit(
        normalStreamSplit.splitId(),
        normalStreamSplit.getStartScn1(),
        normalStreamSplit.getPosition(),
        normalStreamSplit.getServerName(),
        normalStreamSplit.getTableSchemas(),
        new ArrayList<>());
  }

  private void reportFinishedSnapshotSplitsIfNeed() {
    if (!finishedUnackedSplits.isEmpty()) {
      // TODO: 通知协调者，我的split数据已经完成了
      FinishedSnapshotSplitsReportEvent reportEvent =
          new FinishedSnapshotSplitsReportEvent(finishedUnackedSplits);
      context.sendSourceEventToCoordinator(reportEvent);
      LOG.debug("The subtask {} reports offsets of finished snapshot splits {}.", subtaskId, 1);
    }
  }

  private boolean isNewlyAddedTableSplitAndStreamSplit(
      Map<String, SourceSplitState> finishedSplitIds) {
    // Must contain stream split and at least one snapshot split (size >= 2)
    return finishedSplitIds.containsKey(STREAM_SPLIT_ID) && finishedSplitIds.size() >= 2;
  }

  @Override
  protected SourceSplitState initializedState(SourceSplitBase split) {
    LOG.info("initial state:{}", split);
    if (split.isSnapshotSplit()) {
      return new YashanDBSnapshotSplitState(split.asSnapshotSplit());
    } else {
      return new YashanDBStreamSplitState(split.asStreamSplit());
    }
  }

  @Override
  protected SourceSplitBase toSplitType(String s, SourceSplitState sourceSplitState) {
    return sourceSplitState.toSourceSplit();
  }

  @Override
  public void addSplits(List<SourceSplitBase> splits) {
    addSplits(splits, true);
  }

  private void addSplits(List<SourceSplitBase> splits, boolean checkTableChangeForStreamSplit) {
    // restore for finishedUnackedSplits
    List<SourceSplitBase> unfinishedSplits = new ArrayList<>();
    for (SourceSplitBase split : splits) {
      if (split.isSnapshotSplit()) {
        YashanDBSnapshotSplit snapshotSplit = split.asSnapshotSplit();
        if (snapshotSplit.isSnapshotReadFinished()) {
          finishedUnackedSplits.put(snapshotSplit.splitId(), snapshotSplit);
        } else {
          unfinishedSplits.add(snapshotSplit);
          LOG.debug(
              "The subtask {} is skipping split {} because it does not match new table filter.",
              subtaskId,
              split.splitId());
        }
      } else {
        YashanDBStreamSplit streamSplit = split.asStreamSplit();
        // When restore from a checkpoint, the finished split infos may contain some splits
        // for the deleted tables.
        // We need to remove these splits for the deleted tables at the finished split
        // infos.
        if (checkTableChangeForStreamSplit) {
          LOG.info("before checkTableChangeForStreamSplit: " + streamSplit);
          streamSplit = filterOutdatedSplitInfos(streamSplit, (tableId) -> true);
          LOG.info("after checkTableChangeForStreamSplit: " + streamSplit);
        }

        // Try to discovery table schema once for newly added tables when source reader
        // start or restore
        boolean checkNewlyAddedTableSchema =
            !incrementalSourceReaderContext.isHasAssignedStreamSplit();
        incrementalSourceReaderContext.setHasAssignedStreamSplit(true);
        incrementalSourceReaderContext.setPosition(streamSplit.getPosition());
        unfinishedSplits.add(streamSplit);
      }
    }
    // notify split enumerator again about the finished unacked snapshot splits
    reportFinishedSnapshotSplitsIfNeed();
    // add all un-finished splits (including binlog split) to SourceReaderBase
    if (!unfinishedSplits.isEmpty()) {
      super.addSplits(unfinishedSplits);
    } else if (suspendedStreamSplit
        != null) { // only request new snapshot split if the stream split is suspended
      context.sendSplitRequest();
    }
  }

  public static YashanDBStreamSplit filterOutdatedSplitInfos(
      YashanDBStreamSplit streamSplit, Predicate<TableId> currentTableFilter) {
    return streamSplit;
  }

  @Override
  public List<SourceSplitBase> snapshotState(long checkpointId) {
    Position position = incrementalSourceReaderContext.getPosition();
    LOG.debug("snapshot position:{}", incrementalSourceReaderContext.getPosition());
    // unfinished splits
    List<SourceSplitBase> stateSplits = super.snapshotState(checkpointId);
    stateSplits.forEach(
        sourceSplitBase -> {
          if (sourceSplitBase.isStreamSplit()) {
            sourceSplitBase.asStreamSplit().setFirstStart(false);
            if (position != null) {
              sourceSplitBase.asStreamSplit().setPosition(position);
            }
            sourceSplitBase
                .asStreamSplit()
                .setServerName(incrementalSourceReaderContext.getServerName());
          }
        });

    // unfinished splits
    List<SourceSplitBase> unfinishedSplits =
        stateSplits.stream()
            .filter(split -> !finishedUnackedSplits.containsKey(split.splitId()))
            .collect(Collectors.toList());

    // add finished snapshot splits that did not receive ack yet
    unfinishedSplits.addAll(finishedUnackedSplits.values());

    // add stream splits who are uncompleted

    uncompletedStreamSplits.forEach(
        (s, streamSplit) -> {
          if (position != null) {
            streamSplit.setPosition(position);
          }
          streamSplit.setFirstStart(false);
          streamSplit.setServerName(incrementalSourceReaderContext.getServerName());
        });
    unfinishedSplits.addAll(uncompletedStreamSplits.values());

    // add suspended StreamSplit
    if (suspendedStreamSplit != null) {
      unfinishedSplits.add(suspendedStreamSplit);
    }

    logCurrentStreamScn(unfinishedSplits, checkpointId);
    LOG.debug("snapshot:{}", unfinishedSplits);

    if (previousPosition != null) {
      // Push down position, clear archive information.
      incrementalSourceReaderContext.setAppliedPosition(previousPosition);
      previousPosition = incrementalSourceReaderContext.getPosition();
    } else {
      previousPosition = incrementalSourceReaderContext.getPosition();
    }
    return unfinishedSplits;
  }

  private void logCurrentStreamScn(List<SourceSplitBase> splits, long checkpointId) {
    if (!LOG.isInfoEnabled()) {
      return;
    }
    for (SourceSplitBase split : splits) {
      if (!split.isStreamSplit()) {
        return;
      }
      LOG.info(
          "Stream split offset on checkpoint {}: {}",
          checkpointId,
          split.asStreamSplit().getPosition());
    }
  }

  @Override
  public void handleSourceEvents(SourceEvent sourceEvent) {
    if (sourceEvent instanceof FinishedSnapshotSplitsAckEvent) {
      FinishedSnapshotSplitsAckEvent ackEvent = (FinishedSnapshotSplitsAckEvent) sourceEvent;
      LOG.debug(
          "The subtask {} receives ack event for {} from enumerator.",
          subtaskId,
          ackEvent.getFinishedSplits());
      for (String splitId : ackEvent.getFinishedSplits()) {
        this.finishedUnackedSplits.remove(splitId);
      }
    } else if (sourceEvent instanceof FinishedSnapshotSplitsRequestEvent) {
      // report finished snapshot splits
      LOG.debug("The subtask {} receives request to report finished snapshot splits.", subtaskId);
      reportFinishedSnapshotSplitsIfNeed();
    } else if (sourceEvent instanceof StreamSplitMetaEvent) {
      LOG.debug(
          "The subtask {} receives stream meta with group id {}.",
          subtaskId,
          ((StreamSplitMetaEvent) sourceEvent).getMetaGroupId());
      fillMetaDataForStreamSplit((StreamSplitMetaEvent) sourceEvent);
    } else if (sourceEvent instanceof StreamSplitUpdateRequestEvent) {
      System.out.println("暂停stream split");
      suspendStreamSplitReader();
    } else if (sourceEvent instanceof LatestFinishedSplitsNumberEvent) {
      updateStreamSplitFinishedSplitsSize((LatestFinishedSplitsNumberEvent) sourceEvent);
    } else {
      super.handleSourceEvents(sourceEvent);
    }
  }

  protected void updateStreamSplitFinishedSplitsSize(LatestFinishedSplitsNumberEvent sourceEvent) {
    if (suspendedStreamSplit != null) {
      final int finishedSplitsSize = sourceEvent.getLatestFinishedSplitsNumber();
      final YashanDBStreamSplit streamSplit = suspendedStreamSplit;
      suspendedStreamSplit = null;
      this.addSplits(Collections.singletonList(streamSplit), false);

      context.sendSourceEventToCoordinator(new StreamSplitUpdateAckEvent());
      LOG.info(
          "Source reader {} notifies enumerator that stream split has been updated.", subtaskId);

      incrementalSourceReaderContext.wakeupSuspendedStreamSplitReader();
      LOG.info(
          "Source reader {} wakes up suspended stream reader as stream split has been updated.",
          subtaskId);
    } else {
      LOG.warn("Unexpected event {}, this should not happen.", sourceEvent);
    }
  }

  private void suspendStreamSplitReader() {
    incrementalSourceReaderContext.suspendStreamSplitReader();
  }

  private void fillMetaDataForStreamSplit(StreamSplitMetaEvent metadataEvent) {
    YashanDBStreamSplit streamSplit = uncompletedStreamSplits.get(metadataEvent.getSplitId());
    if (streamSplit != null) {
      final int receivedMetaGroupId = metadataEvent.getMetaGroupId();
      final int receivedTotalFinishedSplitSize = metadataEvent.getTotalFinishedSplitSize();
      final int expectedMetaGroupId = 0;
      if (receivedTotalFinishedSplitSize < streamSplit.getFinishedSnapshotSplit().size()) {
        LOG.warn(
            "Source reader {} receives out of bound finished split size. The received finished split size is {}, but expected is {}, truncate it",
            subtaskId,
            receivedTotalFinishedSplitSize,
            streamSplit.getFinishedSnapshotSplit().size());
        //        streamSplit = toNormalStreamSplit(streamSplit, receivedTotalFinishedSplitSize);
        uncompletedStreamSplits.put(streamSplit.splitId(), streamSplit);
      } else if (receivedMetaGroupId == expectedMetaGroupId) {
        Set<String> existedSplitsOfLastGroup =
            streamSplit.getFinishedSnapshotSplit().stream()
                .map(SourceSplitBase::splitId)
                .collect(Collectors.toSet());

        List<YashanDBSnapshotSplit> newAddedMetadataGroup =
            metadataEvent.getMetaGroup().stream()
                .map(this::deserializeSplit)
                .filter(r -> !existedSplitsOfLastGroup.contains(r.splitId()))
                .collect(Collectors.toList());
        uncompletedStreamSplits.put(streamSplit.splitId(), streamSplit);

        LOG.info("Fill metadata of group {} to stream split", newAddedMetadataGroup.size());
      } else {
        LOG.warn(
            "Received out of oder metadata event for split {}, the received meta group id is {}, but expected is {}, ignore it",
            metadataEvent.getSplitId(),
            receivedMetaGroupId,
            expectedMetaGroupId);
      }
      requestStreamSplitMetaIfNeeded(uncompletedStreamSplits.get(streamSplit.splitId()));
    } else {
      LOG.warn(
          "Received metadata event for split {}, but the uncompleted split map does not contain it",
          metadataEvent.getSplitId());
    }
  }

  private void requestStreamSplitMetaIfNeeded(YashanDBStreamSplit streamSplit) {
    final String splitId = streamSplit.splitId();
    LOG.info("The meta of stream split {} has been collected success", splitId);
    this.addSplits(Collections.singletonList(streamSplit));
  }

  public YashanDBSnapshotSplit deserializeSplit(byte[] serialized) {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
        ObjectInputStream ois = new ObjectInputStream(bais)) {

      // 读取和反序列化对象
      Object deserializedObject = ois.readObject(); // 反序列化对象

      // 根据实际情况进行类型转换
      return (YashanDBSnapshotSplit) deserializedObject;
    } catch (IOException | ClassNotFoundException e) {
      // 处理异常
      throw new RuntimeException(e);
    }
  }
}
