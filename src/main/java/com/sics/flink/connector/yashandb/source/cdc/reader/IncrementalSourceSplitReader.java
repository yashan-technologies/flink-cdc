package com.sics.flink.connector.yashandb.source.cdc.reader;

import static com.sics.flink.connector.yashandb.source.YashanDBSourceReader.STREAM_SPLIT_ID;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.FetchTask;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.Fetcher;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.IncrementalSourceScanFetcher;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.IncrementalSourceStreamFetcher;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.YashanDBScanFetchTask;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.YashanDBStreamFetchTask;
import com.sics.flink.connector.yashandb.source.cdc.record.ChangeEventRecords;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.ystream.result.Position;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import javax.annotation.Nullable;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IncrementalSourceSplitReader<C extends YashanDBSourceConfig>
    implements SplitReader<SourceRecords, SourceSplitBase> {

  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceSplitReader.class);

  private final ArrayDeque<YashanDBSnapshotSplit> snapshotSplits;
  private final ArrayDeque<YashanDBStreamSplit> streamSplits;
  private final int subtaskId;

  @Nullable private Fetcher<SourceRecords, SourceSplitBase> currentFetcher;

  @Nullable private IncrementalSourceScanFetcher reusedScanFetcher;
  @Nullable private IncrementalSourceStreamFetcher reusedStreamFetcher;

  @Nullable private String currentSplitId;
  private final YashandbDialect dialect;
  private final C sourceConfig;

  private final IncrementalSourceReaderContext context;

  private final Timer watermarkTimer;
  private boolean isScheduled = false;

  public IncrementalSourceSplitReader(
      int subtaskId,
      YashandbDialect dialect,
      C sourceConfig,
      IncrementalSourceReaderContext context) {
    this.subtaskId = subtaskId;
    this.snapshotSplits = new ArrayDeque<>();
    this.streamSplits = new ArrayDeque<>(1);
    this.dialect = dialect;
    this.sourceConfig = sourceConfig;
    this.context = context;
    watermarkTimer = new Timer();
  }

  public static class WaterMark extends TimerTask {
    private IncrementalSourceSplitReader reader;

    public WaterMark(IncrementalSourceSplitReader reader) {
      this.reader = reader;
    }

    @Override
    public void run() {
      this.reader.setWatermark();
    }
  }

  @Override
  public RecordsWithSplitIds<SourceRecords> fetch() throws IOException {

    try {
      suspendStreamReaderIfNeed();
      if (!isScheduled) {
        watermarkTimer.schedule(new WaterMark(this), 1200L, 5000L);
        isScheduled = true;
      }
      // fetch下一批数据
      return pollSplitRecords();
    } catch (Exception e) {
      LOG.warn("fetch data failed.", e);
      throw new IOException(e);
    }
  }

  public void setWatermark() {
    try {
      Position appliedPosition = context.getAppliedPosition();
      if (reusedStreamFetcher != null && appliedPosition != null) {
        LOG.info("push down position:{}", appliedPosition);
        reusedStreamFetcher.setWatermark(appliedPosition);
        context.setAppliedPosition(null);
      }
    } catch (Exception e) {
      LOG.warn("set watermark error", e);
    }
  }

  /** Suspends stream reader until updated stream split join again.暂停流读取器，直到更新的流拆分再次加入。 */
  private void suspendStreamReaderIfNeed() throws Exception {
    if (currentFetcher instanceof IncrementalSourceStreamFetcher
        && context.isStreamSplitReaderSuspended()
        && !currentFetcher.isFinished()) {
      ((IncrementalSourceStreamFetcher) currentFetcher).stopReadTask();
      LOG.info("Suspend stream reader to wait the stream split update.");
    }
  }

  @Override
  public void handleSplitsChanges(SplitsChange<SourceSplitBase> splitsChanges) {
    if (!(splitsChanges instanceof SplitsAddition)) {
      throw new UnsupportedOperationException(
          String.format("The SplitChange type of %s is not supported.", splitsChanges.getClass()));
    }

    LOG.debug("Handling split change {}", splitsChanges);
    for (SourceSplitBase split : splitsChanges.splits()) {
      if (split.isSnapshotSplit()) {
        snapshotSplits.add(split.asSnapshotSplit());
      } else {
        streamSplits.add(split.asStreamSplit());
      }
    }
  }

  @Override
  public void wakeUp() {}

  @Override
  public void close() throws Exception {
    try {
      LOG.info("IncrementalSourceSplitReader start to close.");
      watermarkTimer.cancel();
    } catch (Exception e) {
      LOG.warn("ystream position push down close error", e);
    }
    // Set context isRunning to false to unblock YstreamReadTask
    context.setRunning(false);
    closeScanFetcher();
    closeStreamFetcher();
    LOG.info("IncrementalSourceSplitReader finish to close.");
  }

  private ChangeEventRecords pollSplitRecords() throws InterruptedException, SQLException {
    Iterator<SourceRecords> dataIt = null;
    if (this.currentFetcher == null) {
      if (!this.streamSplits.isEmpty()) {
        YashanDBStreamSplit nextSplit = this.streamSplits.poll();
        LOG.info("submit stream split: {}", nextSplit);
        this.submitStreamSplit(nextSplit);
      } else if (!snapshotSplits.isEmpty()) {
        YashanDBSnapshotSplit snapshotSplit = snapshotSplits.poll();
        LOG.info("submit snapshot split: {}", snapshotSplit);
        submitSnapshotSplit(snapshotSplit);
      } else {
        LOG.info("No available split to read.");
      }

      if (this.currentFetcher != null) {
        dataIt = this.currentFetcher.pollSplitRecords();
        context.setPosition(currentFetcher.getPosition());
        if (context.getServerName() == null) {
          context.setServerName(currentFetcher.getServerName());
        }
      } else {
        this.currentSplitId = null;
      }
      return dataIt == null ? this.finishedSplit() : this.forRecords(dataIt);
    } else if (currentFetcher instanceof IncrementalSourceScanFetcher) {
      // (2) try to switch to stream split reading util current snapshot split finished
      dataIt = currentFetcher.pollSplitRecords();
      if (dataIt != null) {
        // first fetch data of snapshot split, return and emit the records of snapshot split
        ChangeEventRecords records;
        records = forRecords(dataIt);
        if (((IncrementalSourceScanFetcher) currentFetcher).hasNextElement()) {
          context.setPosition(currentFetcher.getPosition());
          return records;
        }
        // 有发派的流式split
        records = forRecords(dataIt);
        if (((IncrementalSourceScanFetcher) currentFetcher).hasNextElement()) {
          context.setPosition(currentFetcher.getPosition());
          return records;
        }
        // 发送新的snapshot
        YashanDBSnapshotSplit nextSplit = snapshotSplits.poll();
        if (nextSplit != null) {
          if (reusedScanFetcher == null) {
            throw new IllegalStateException();
          }
          submitSnapshotSplit(nextSplit);
        } else {
          closeScanFetcher();
        }
        context.setPosition(currentFetcher.getPosition());
        return records;
      } else {
        if (context.isHasAssignedStreamSplit()) {
          ChangeEventRecords records = forNewAddedTableFinishedSplit(currentSplitId, dataIt);
          context.setPosition(currentFetcher.getPosition());
          closeScanFetcher();
          closeStreamFetcher();
          return records;
        } else {
          return finishedSplit();
        }
      }
    } else if (currentFetcher instanceof IncrementalSourceStreamFetcher) {
      // (3) switch to snapshot split reading if there are newly added snapshot splits
      dataIt = currentFetcher.pollSplitRecords();
      context.setPosition(currentFetcher.getPosition());
      if (dataIt != null) {
        YashanDBSnapshotSplit nextSplit = snapshotSplits.poll();
        if (nextSplit != null) {
          closeStreamFetcher();
          LOG.info("It's turn to switch next fetch reader to snapshot split reader");
          submitSnapshotSplit(nextSplit);
        }
        return ChangeEventRecords.forRecords(STREAM_SPLIT_ID, dataIt);
      } else {
        // null will be returned after receiving suspend stream event
        // finish current stream split reading
        closeStreamFetcher();
        return finishedSplit();
      }
    } else {
      throw new IllegalStateException("Unsupported reader type.");
    }
  }

  private ChangeEventRecords finishedSplit() {
    final ChangeEventRecords finishedRecords = ChangeEventRecords.forFinishedSplit(currentSplitId);
    currentSplitId = null;
    return finishedRecords;
  }

  /**
   * Finishes new added snapshot split, mark the stream split as finished too, we will add the
   * stream split back in {@code MySqlSourceReader}.
   */
  private ChangeEventRecords forNewAddedTableFinishedSplit(
      final String splitId, final Iterator<SourceRecords> recordsForSplit) {
    final Set<String> finishedSplits = new HashSet<>();
    finishedSplits.add(splitId);
    finishedSplits.add(STREAM_SPLIT_ID);
    currentSplitId = null;
    return new ChangeEventRecords(splitId, recordsForSplit, finishedSplits);
  }

  private ChangeEventRecords forRecords(Iterator<SourceRecords> dataIt) {
    // If Collections. singleton (splitId) has a value but no data is inside, send a request to
    // fetchManager to request the next split。
    return ChangeEventRecords.forRecords(currentSplitId, dataIt);
  }

  private void submitSnapshotSplit(YashanDBSnapshotSplit snapshotSplit) throws SQLException {
    currentSplitId = snapshotSplit.splitId();
    currentFetcher = getScanFetcher();
    FetchTask<SourceSplitBase> fetchTask = new YashanDBScanFetchTask(snapshotSplit);
    currentFetcher.submitTask(fetchTask);
  }

  private void submitStreamSplit(YashanDBStreamSplit streamSplit) throws SQLException {
    currentSplitId = streamSplit.splitId();
    currentFetcher = getStreamFetcher();
    FetchTask<SourceSplitBase> fetchTask = new YashanDBStreamFetchTask(streamSplit);
    currentFetcher.submitTask(fetchTask);
  }

  private IncrementalSourceScanFetcher getScanFetcher() throws SQLException {
    if (reusedScanFetcher == null) {
      reusedScanFetcher =
          new IncrementalSourceScanFetcher(new JdbcSourceFetchTaskContext(sourceConfig), subtaskId);
    }
    return reusedScanFetcher;
  }

  private IncrementalSourceStreamFetcher getStreamFetcher() throws SQLException {
    if (reusedStreamFetcher == null) {
      reusedStreamFetcher =
          new IncrementalSourceStreamFetcher(
              new JdbcSourceFetchTaskContext(sourceConfig), subtaskId, context);
    }
    return reusedStreamFetcher;
  }

  private void closeScanFetcher() {
    if (reusedScanFetcher != null) {
      LOG.info("Close snapshot reader {}", reusedScanFetcher.getClass().getCanonicalName());
      reusedScanFetcher.close();
      if (currentFetcher == reusedScanFetcher) {
        currentFetcher = null;
      }
      reusedScanFetcher = null;
    }
  }

  private void closeStreamFetcher() {
    if (reusedStreamFetcher != null) {
      LOG.info("Close stream reader {}", reusedStreamFetcher.getClass().getCanonicalName());
      reusedStreamFetcher.close();
      if (currentFetcher == reusedStreamFetcher) {
        currentFetcher = null;
      }
      reusedStreamFetcher = null;
    }
  }
}
