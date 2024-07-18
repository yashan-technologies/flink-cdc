package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.reader.IncrementalSourceSplitReader;
import com.sics.flink.connector.yashandb.split.SourceRecords;
import com.sics.flink.connector.yashandb.split.SourceSplitState;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.split.YashanDBSourceSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplitState;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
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
    extends SourceReaderBase<SourceRecords, T, YashanDBSourceSplit, SourceSplitState> {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBSourceReader.class);
  public static final String STREAM_SPLIT_ID = "stream-split";
  /**
   * Snapshot spit which is read finished, but not notify and receive ack event from enumerator to
   * update snapshot splits information (such as high_watermark).
   */
  private final Map<String, YashanDBSnapshotSplit> finishedUnackedSplits;

  private final int subtaskId;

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
  protected void onSplitFinished(Map<String, SourceSplitState> map) {
    // 在回调过程中对完成的分片进行处理。
    // TODO： 增量阶段的分片不会完成
    if (isNewlyAddedTableSplitAndStreamSplit(map)) {
      // 移出该split
      SourceSplitState streamSplitState = map.remove(STREAM_SPLIT_ID);

      // 标记读已经结束，但是没收到回调通知的
      map.values()
          .forEach(
              newAddedSplitState ->
                  finishedUnackedSplits.put(
                      newAddedSplitState.toSourceSplit().splitId(),
                      newAddedSplitState.asSnapshotSplitState().toSourceSplit()));
      Preconditions.checkState(map.values().size() == 1);
      LOG.info(
          "Source reader {} finished stream split and snapshot split {}",
          subtaskId,
          map.values().iterator().next().toSourceSplit().splitId());
      this.addSplits(Collections.singletonList(streamSplitState.toSourceSplit()));
    } else {
      System.out.println("dsdssdsd");
    }
  }

  private boolean isNewlyAddedTableSplitAndStreamSplit(
      Map<String, SourceSplitState> finishedSplitIds) {
    return finishedSplitIds.containsKey(STREAM_SPLIT_ID) && finishedSplitIds.size() == 2;
  }

  @Override
  protected SourceSplitState initializedState(YashanDBSourceSplit split) {
    return new YashanDBStreamSplitState(split.asStreamSplit());
  }

  @Override
  protected YashanDBSourceSplit toSplitType(String s, SourceSplitState sourceSplitState) {
    return sourceSplitState.toSourceSplit();
  }
}
