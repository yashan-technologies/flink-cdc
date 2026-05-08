package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.concurrent.ThreadFactoryBuilder;
import com.sics.flink.connector.yashandb.source.cdc.reader.IncrementalSourceReaderContext;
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
import org.apache.commons.collections.iterators.ArrayIterator;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IncrementalSourceStreamFetcher implements Fetcher<SourceRecords, SourceSplitBase> {
  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceStreamFetcher.class);
  public static final Duration RETURN_CONTROL_INTERVAL = Duration.ofSeconds(5);
  private final FetchTask.Context taskContext;
  private final ExecutorService executorService;
  private final Set<TableId> pureStreamPhaseTables;

  private volatile ArrayBlockingQueue<SourceRecords> queue;
  private volatile boolean currentTaskRunning;
  private volatile Throwable readException;

  private FetchTask<SourceSplitBase> streamFetchTask;
  private YashanDBStreamSplit currentStreamSplit;
  //    private Map<TableId, List<FinishedSnapshotSplitInfo>> finishedSplitsInfo;
  // tableId -> the max splitHighWatermark
  private Map<TableId, String> maxSplitHighWatermarkMap;

  private static final long READER_CLOSE_TIMEOUT_SECONDS = 30L;
  private Position position;
  private IncrementalSourceReaderContext sourceReaderContext;

  public IncrementalSourceStreamFetcher(
      FetchTask.Context taskContext, int subTaskId, IncrementalSourceReaderContext context) {
    this.taskContext = taskContext;
    ThreadFactory threadFactory =
        new ThreadFactoryBuilder().setNameFormat("debezium-reader-" + subTaskId).build();
    this.executorService = Executors.newSingleThreadExecutor(threadFactory);
    this.currentTaskRunning = true;
    this.pureStreamPhaseTables = new HashSet<>();
    this.sourceReaderContext = context;
  }

  public void setWatermark(Position position) {
    ((YashanDBStreamFetchTask) this.streamFetchTask).setWatermark(position);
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
    if (currentTaskRunning) {
      SourceRecords event = queue.poll(5, TimeUnit.MILLISECONDS);
      if (event == null && !isFinished()) {
        // 修复线程无法回收问题，要返回非空，否则将会导致split读取结束。
        return new ArrayIterator();
      }
      if (event == null) {
        return null;
      }
      if (!event.getSourceRecordList().isEmpty()) {
        position = event.getSourceRecordList().get(0).getPosition();
        LOG.debug("position:{}", position);
      }
      List<SourceRecords> sourceRecordsSet = new ArrayList<>();

      sourceRecordsSet.add(event);
      return sourceRecordsSet.iterator();
    } else {
      SourceRecords event = queue.poll();
      if (event != null) {
        position = event.getSourceRecordList().get(0).getPosition();
        LOG.debug("position:{}", position);
        List<SourceRecords> sourceRecordsSet = new ArrayList<>();
        sourceRecordsSet.add(event);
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
          executorService.shutdownNow();
        }
      }
    } catch (Exception e) {
      LOG.error("Close stream fetcher error", e);
    } finally {
      // Ensure currentTaskRunning is set to false to unblock pollSplitRecords()
      this.currentTaskRunning = false;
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
