package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.sics.flink.connector.yashandb.source.cdc.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.ystream.result.Position;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 全量阶段 */
public class IncrementalSourceScanFetcher implements Fetcher<SourceRecords, SourceSplitBase> {

  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceScanFetcher.class);

  public AtomicBoolean hasNextElement;
  public AtomicBoolean reachEnd;

  private final FetchTask.Context taskContext;
  private final ExecutorService executorService;
  private volatile ArrayBlockingQueue<DataChangeEvent> queue;
  private volatile Throwable readException;

  // task to read snapshot for current split
  private FetchTask<SourceSplitBase> snapshotSplitReadTask;
  private YashanDBSnapshotSplit currentSnapshotSplit;

  private static final long READER_CLOSE_TIMEOUT_SECONDS = 30L;
  private Position position;

  public IncrementalSourceScanFetcher(FetchTask.Context taskContext, int subtaskId) {
    this.taskContext = taskContext;
    ThreadFactory threadFactory =
        new ThreadFactoryBuilder()
            .setNameFormat("debezium-snapshot-reader-" + subtaskId)
            .setUncaughtExceptionHandler((thread, throwable) -> setReadException(throwable))
            .build();
    this.executorService = Executors.newSingleThreadExecutor(threadFactory);
    this.hasNextElement = new AtomicBoolean(false);
    this.reachEnd = new AtomicBoolean(false);
  }

  private void setReadException(Throwable throwable) {
    LOG.error(
        "Execute snapshot read task for snapshot split {} fail", currentSnapshotSplit, throwable);
    if (readException == null) {
      readException = throwable;
    } else {
      readException.addSuppressed(throwable);
    }
  }

  public boolean hasNextElement() {
    return !isFinished() || !queue.isEmpty();
  }

  @Override
  public void submitTask(FetchTask<SourceSplitBase> fetchTask) {
    this.snapshotSplitReadTask = fetchTask;
    this.currentSnapshotSplit = fetchTask.getSplit().asSnapshotSplit();
    taskContext.configure(currentSnapshotSplit);
    this.queue = taskContext.getQueue();
    this.hasNextElement.set(true);
    this.reachEnd.set(false);

    executorService.execute(
        () -> {
          try {
            snapshotSplitReadTask.execute(taskContext);
          } catch (Exception e) {
            setReadException(e);
          }
        });
  }

  @Override
  public boolean isFinished() {
    return currentSnapshotSplit == null
        || (!snapshotSplitReadTask.isRunning() && !hasNextElement.get() && reachEnd.get());
  }

  @Nullable
  @Override
  public Iterator<SourceRecords> pollSplitRecords() throws InterruptedException {

    if (hasNextElement.get()) {
      boolean reachEnd = false;
      while (!reachEnd) {
        checkReadException();
        // TODO: 批量读取
        DataChangeEvent batch = queue.poll(5, TimeUnit.MILLISECONDS);
        while (batch == null && snapshotSplitReadTask.isRunning()) {
          batch = queue.poll(5, TimeUnit.MILLISECONDS);
        }
        if (batch == null) {
          batch = queue.poll(5, TimeUnit.MILLISECONDS);
          if (batch == null) {
            break;
          }
        }
        final List<SourceRecord> normalizedRecords = new ArrayList<>();
        normalizedRecords.add(batch.getRecord());
        final List<SourceRecords> sourceRecordsSet = new ArrayList<>();
        sourceRecordsSet.add(new SourceRecords(normalizedRecords));
        return sourceRecordsSet.iterator();
      }
      // snapshot split return its data once
      hasNextElement.set(false);
    }
    // the data has been polled, no more data
    reachEnd.compareAndSet(false, true);
    return null;
  }

  private void checkReadException() {
    if (readException != null) {
      throw new FlinkRuntimeException(
          String.format(
              "Read split %s error due to %s.", currentSnapshotSplit, readException.getMessage()),
          readException);
    }
  }

  @Override
  public void close() {
    try {
      if (taskContext != null) {
        taskContext.close();
      }

      if (snapshotSplitReadTask != null) {
        snapshotSplitReadTask.close();
      }

      if (executorService != null) {
        executorService.shutdown();
        if (!executorService.awaitTermination(READER_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
          LOG.warn("Failed to close the scan fetcher in {} seconds.", READER_CLOSE_TIMEOUT_SECONDS);
        }
      }
    } catch (Exception e) {
      LOG.error("Close scan fetcher error", e);
    }
  }

  @Override
  public Position getPosition() {
    return this.position;
  }

  @Override
  public String getServerName() {
    return taskContext.getServerName();
  }

  public ExecutorService getExecutorService() {
    return executorService;
  }
}
