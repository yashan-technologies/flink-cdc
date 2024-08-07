package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.ystream.result.Position;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IncrementalSourceStreamFetcher implements Fetcher<SourceRecords, SourceSplitBase> {
  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceStreamFetcher.class);
  public static final Duration RETURN_CONTROL_INTERVAL = Duration.ofSeconds(5);
  private final FetchTask.Context taskContext;
  private final ExecutorService executorService;
  private final Set<TableId> pureStreamPhaseTables;

  private volatile ArrayBlockingQueue<DataChangeEvent> queue;
  private volatile boolean currentTaskRunning;
  private volatile Throwable readException;

  private FetchTask<SourceSplitBase> streamFetchTask;
  private YashanDBStreamSplit currentStreamSplit;
  //    private Map<TableId, List<FinishedSnapshotSplitInfo>> finishedSplitsInfo;
  // tableId -> the max splitHighWatermark
  private Map<TableId, String> maxSplitHighWatermarkMap;

  private static final long READER_CLOSE_TIMEOUT_SECONDS = 30L;
  private Position position;

  public IncrementalSourceStreamFetcher(FetchTask.Context taskContext, int subTaskId) {
    this.taskContext = taskContext;
    ThreadFactory threadFactory =
        new ThreadFactoryBuilder().setNameFormat("debezium-reader-" + subTaskId).build();
    this.executorService = Executors.newSingleThreadExecutor(threadFactory);
    this.currentTaskRunning = true;
    this.pureStreamPhaseTables = new HashSet<>();
  }

  public void setYstreamClientBootAppliedPosition(Position position) {
    ((YashanDBStreamFetchTask) this.streamFetchTask).setYstreamClientBootAppliedPosition(position);
  }

  @Override
  public void submitTask(FetchTask<SourceSplitBase> fetchTask) {
    this.streamFetchTask = fetchTask;

    this.currentStreamSplit = fetchTask.getSplit().asStreamSplit();
    position = currentStreamSplit.getPosition();
    configureFilter();
    // 配置上下文
    taskContext.configure(currentStreamSplit);
    // 中间缓存池
    this.queue = taskContext.getQueue();
    executorService.submit(
        () -> {
          try {
            streamFetchTask.execute(taskContext);
          } catch (Exception e) {
            LOG.error(
                String.format(
                    "Execute stream read task for stream split %s fail", currentStreamSplit),
                e);
            readException = e;
          } finally {
            try {
              stopReadTask();
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          }
        });
  }

  @Override
  public boolean isFinished() {
    return currentStreamSplit == null || !currentTaskRunning;
  }

  @Nullable
  @Override
  public Iterator<SourceRecords> pollSplitRecords() throws InterruptedException {
    // TODO: 一批读取
    checkReadException();
    final List<SourceRecord> sourceRecords = new ArrayList<>();
    if (currentTaskRunning) {
      DataChangeEvent event = queue.poll();
      while (event == null && !isFinished()) {
        Thread.sleep(5);
        event = queue.poll();
      }
      if (event != null) {
        if (shouldEmit(event.getRecord())) {
          sourceRecords.add(event.getRecord());
        } else {
          LOG.debug("{} data change event should not emit", event);
        }
      } else {
        return null;
      }
      if (!sourceRecords.isEmpty()) {
        position = sourceRecords.get(0).getPosition();
        LOG.info("position:{}", position);
      }
      List<SourceRecords> sourceRecordsSet = new ArrayList<>();

      sourceRecordsSet.add(new SourceRecords(sourceRecords));
      return sourceRecordsSet.iterator();
    } else {
      DataChangeEvent event = queue.poll();
      if (event != null) {
        if (shouldEmit(event.getRecord())) {
          sourceRecords.add(event.getRecord());
          position = sourceRecords.get(0).getPosition();
          LOG.info("position:{}", position);
        } else {
          LOG.debug("{} data change event should not emit", event);
        }
        List<SourceRecords> sourceRecordsSet = new ArrayList<>();
        sourceRecordsSet.add(new SourceRecords(sourceRecords));
        return sourceRecordsSet.iterator();
      } else {
        return null;
      }
    }
  }

  private void checkReadException() {
    if (readException != null) {
      throw new FlinkRuntimeException(
          String.format(
              "Read split %s error due to %s.", currentStreamSplit, readException.getMessage()),
          readException);
    }
  }

  @Override
  public void close() {
    try {
      // gracefully stop streamFetchTask, e.g. during shutdown
      stopReadTask();
      if (executorService != null) {
        executorService.shutdown();
        if (!executorService.awaitTermination(READER_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
          LOG.warn(
              "Failed to close the stream fetcher in {} seconds.", READER_CLOSE_TIMEOUT_SECONDS);
        }
      }
    } catch (Exception e) {
      LOG.error("Close stream fetcher error", e);
    }
  }

  @Override
  public Position getPosition() {
    return position;
  }

  @Override
  public String getServerName() {
    return taskContext.getServerName();
  }

  /**
   * Returns the record should emit or not.
   *
   * <p>The watermark signal algorithm is the stream split reader only sends the change event that
   * belongs to its finished snapshot splits. For each snapshot split, the change event is valid
   * since the offset is after its high watermark.
   *
   * <pre> E.g: the data input is :
   *    snapshot-split-0 info : [0,    1024) highWatermark0
   *    snapshot-split-1 info : [1024, 2048) highWatermark1
   *  the data output is:
   *  only the change event belong to [0,    1024) and offset is after highWatermark0 should send,
   *  only the change event belong to [1024, 2048) and offset is after highWatermark1 should send.
   * </pre>
   */
  private boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
      TableId tableId = taskContext.getTableId(sourceRecord);
      Position position = taskContext.getStreamOffset(sourceRecord);
      if (hasEnterPureStreamPhase(tableId, position)) {
        return true;
      }
      return false;
    }
    // always send the schema change event and signal event
    // we need record them to state of Flink
    return true;
  }

  private boolean hasEnterPureStreamPhase(TableId tableId, Position position) {
    if (pureStreamPhaseTables.contains(tableId)) {
      return true;
    }
    // the existed tables those have finished snapshot reading
    if (maxSplitHighWatermarkMap.containsKey(tableId)) {
      pureStreamPhaseTables.add(tableId);
      return true;
    }

    // Use still need to capture new sharding table if user disable scan new added table,
    // The history records for all new added tables(including sharding table and normal table)
    // will be capture after restore from a savepoint if user enable scan new added table
    if (!taskContext.getSourceConfig().isScanNewlyAddedTableEnabled()) {
      // the new added sharding table without history records
      return !maxSplitHighWatermarkMap.containsKey(tableId);
    }
    return false;
  }

  private void configureFilter() {
    //        List<FinishedSnapshotSplitInfo> finishedSplitInfos =
    //                currentStreamSplit.getFinishedSnapshotSplitInfos();
    //        Map<TableId, List<FinishedSnapshotSplitInfo>> splitsInfoMap = new HashMap<>();
    Map<TableId, String> tableIdOffsetPositionMap = new HashMap<>();
    // startup mode which is stream only
    if (taskContext.getSourceConfig().getStartupOptions().isStreamOnly()) {
      // TODO:
      //      for (TableId tableId : currentStreamSplit.getTableSchemas().keySet()) {
      //        tableIdOffsetPositionMap.put(tableId, currentStreamSplit.getStartScn());
      //      }
    }
    // startup mode which includes snapshot phase
    else {
      // TODO:
    }

    this.maxSplitHighWatermarkMap = tableIdOffsetPositionMap;
    this.pureStreamPhaseTables.clear();
  }

  public void stopReadTask() throws Exception {
    this.currentTaskRunning = false;

    if (taskContext != null) {
      taskContext.close();
    }

    if (streamFetchTask != null) {
      streamFetchTask.close();
    }
  }
}
