package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.reader.IncrementalSourceSplitReader;
import com.sics.flink.connector.yashandb.split.SourceRecords;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.SourceSplitState;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplitState;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplitState;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.source.SourceReaderContext;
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

  /**
   * Steam split在split阅读器中暂停读取并等待枚举器中的LatestFinishedSplitsNumberEvent，稍后将添加Spilt并变为未完成的StreamSplits。
   */
  protected volatile YashanDBStreamSplit suspendedStreamSplit;

  /**
   * Stream split which lack and wait for snapshot splits information from enumerator, will addSplit
   * and add back to split reader if snapshot split information is enough.
   */
  protected final Map<String, YashanDBStreamSplit> uncompletedStreamSplits;

  public YashanDBSourceReader(
      FutureCompletingBlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
      Supplier<IncrementalSourceSplitReader<C>> splitFetcherManager,
      RecordEmitter<SourceRecords, T, SourceSplitState> recordEmitter,
      Configuration config,
      SourceReaderContext context) {
    super(
        elementsQueue,
        new SingleThreadFetcherManager(elementsQueue, splitFetcherManager),
        recordEmitter,
        config,
        context);
    this.finishedUnackedSplits = new HashMap<>();
    this.uncompletedStreamSplits = new HashMap<>();
    this.subtaskId = context.getIndexOfSubtask();
  }

  @Override
  public void start() {
    if (this.getNumberOfCurrentlyAssignedSplits() <= 1) {
      this.context.sendSplitRequest();
    }
  }

  @Override
  protected void onSplitFinished(Map<String, SourceSplitState> finishedSplitIds) {
    // 在回调过程中对完成的分片进行处理。
    // TODO： 增量阶段的分片不会完成
    boolean requestNextSplit = true;
    if (isNewlyAddedTableSplitAndStreamSplit(finishedSplitIds)) {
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
      System.out.println("进入finish ");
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
          //          if (context.isStreamSplitReaderSuspended()) {
          //            suspendedStreamSplit = toSuspendedStreamSplit(sourceSplit.asStreamSplit());
          //            LOG.info(
          //                    "Source reader {} suspended stream split reader success after the
          // newly added table process, current offset {}",
          //                    subtaskId,
          //                    suspendedStreamSplit.getStartingOffset());
          //            context.sendSourceEventToCoordinator(
          //                    new LatestFinishedSplitsNumberRequestEvent());
          //            // do not request next split when the reader is suspended
          //            requestNextSplit = false;
          //          }
          requestNextSplit = false;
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

  private void reportFinishedSnapshotSplitsIfNeed() {
    if (!finishedUnackedSplits.isEmpty()) {
      // TODO: 通知协调者，我的split数据已经完成了
      // context.sendSourceEventToCoordinator(reportEvent);
      LOG.debug("The subtask {} reports offsets of finished snapshot splits {}.", subtaskId, 1);
    }
  }

  private boolean isNewlyAddedTableSplitAndStreamSplit(
      Map<String, SourceSplitState> finishedSplitIds) {
    return finishedSplitIds.containsKey(STREAM_SPLIT_ID) && finishedSplitIds.size() == 2;
  }

  @Override
  protected SourceSplitState initializedState(SourceSplitBase split) {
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
  public List<SourceSplitBase> snapshotState(long checkpointId) {
    // unfinished splits
    List<SourceSplitBase> stateSplits = super.snapshotState(checkpointId);

    // unfinished splits
    List<SourceSplitBase> unfinishedSplits =
        stateSplits.stream()
            .filter(split -> !finishedUnackedSplits.containsKey(split.splitId()))
            .collect(Collectors.toList());

    // add finished snapshot splits that did not receive ack yet
    unfinishedSplits.addAll(finishedUnackedSplits.values());

    // add stream splits who are uncompleted
    unfinishedSplits.addAll(uncompletedStreamSplits.values());

    // add suspended StreamSplit
    if (suspendedStreamSplit != null) {
      unfinishedSplits.add(suspendedStreamSplit);
    }

    logCurrentStreamOffsets(unfinishedSplits, checkpointId);

    return unfinishedSplits;
  }

  private void logCurrentStreamOffsets(List<SourceSplitBase> splits, long checkpointId) {
    if (!LOG.isInfoEnabled()) {
      return;
    }
    for (SourceSplitBase split : splits) {
      if (!split.isStreamSplit()) {
        return;
      }
      String startScn = split.asStreamSplit().getStartScn();
      LOG.info("Stream split offset on checkpoint {}: {}", checkpointId, startScn);
    }
  }
}
