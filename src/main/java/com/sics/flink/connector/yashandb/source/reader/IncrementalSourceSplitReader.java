package com.sics.flink.connector.yashandb.source.reader;

import static com.sics.flink.connector.yashandb.source.YashanDBSourceReader.STREAM_SPLIT_ID;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.source.reader.external.FetchTask;
import com.sics.flink.connector.yashandb.source.reader.external.Fetcher;
import com.sics.flink.connector.yashandb.source.reader.external.IncrementalSourceScanFetcher;
import com.sics.flink.connector.yashandb.source.reader.external.IncrementalSourceStreamFetcher;
import com.sics.flink.connector.yashandb.source.reader.external.YashanDBStreamFetchTask;
import com.sics.flink.connector.yashandb.split.SourceRecords;
import com.sics.flink.connector.yashandb.split.YashanDBSourceSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IncrementalSourceSplitReader<C extends YashanDBSourceConfig>
    implements SplitReader<SourceRecords, YashanDBSourceSplit> {

  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceSplitReader.class);

  //    private final ArrayDeque<SnapshotSplit> snapshotSplits;
  private final ArrayDeque<YashanDBStreamSplit> streamSplits;
  private final int subtaskId;

  @Nullable private Fetcher<SourceRecords, YashanDBSourceSplit> currentFetcher;

  @Nullable private IncrementalSourceScanFetcher reusedScanFetcher;
  @Nullable private IncrementalSourceStreamFetcher reusedStreamFetcher;

  @Nullable private String currentSplitId;
  private final YashandbDialect dialect;
  private final C sourceConfig;

  private final IncrementalSourceReaderContext context;

  public IncrementalSourceSplitReader(
      int subtaskId,
      YashandbDialect dialect,
      C sourceConfig,
      IncrementalSourceReaderContext context) {
    this.subtaskId = subtaskId;
    //        this.snapshotSplits = new ArrayDeque<>();
    this.streamSplits = new ArrayDeque<>(1);
    this.dialect = dialect;
    this.sourceConfig = sourceConfig;
    this.context = context;
  }

  @Override
  public RecordsWithSplitIds<SourceRecords> fetch() throws IOException {

    try {
      suspendStreamReaderIfNeed();
      return pollSplitRecords();
    } catch (Exception e) {
      LOG.warn("fetch data failed.", e);
      throw new IOException(e);
    }
  }

  /** Suspends stream reader until updated stream split join again. */
  private void suspendStreamReaderIfNeed() throws Exception {
    if (currentFetcher != null
        && currentFetcher instanceof IncrementalSourceStreamFetcher
        && context.isStreamSplitReaderSuspended()
        && !currentFetcher.isFinished()) {
      ((IncrementalSourceStreamFetcher) currentFetcher).stopReadTask();
      LOG.info("Suspend stream reader to wait the stream split update.");
    }
  }

  @Override
  public void handleSplitsChanges(SplitsChange<YashanDBSourceSplit> splitsChanges) {
    if (!(splitsChanges instanceof SplitsAddition)) {
      throw new UnsupportedOperationException(
          String.format("The SplitChange type of %s is not supported.", splitsChanges.getClass()));
    }

    LOG.debug("Handling split change {}", splitsChanges);
    for (YashanDBSourceSplit split : splitsChanges.splits()) {
      if (split.isSnapshotSplit()) {
        //                snapshotSplits.add(split.asSnapshotSplit());
        // TODO:
      } else {
        streamSplits.add(split.asStreamSplit());
      }
    }
  }

  @Override
  public void wakeUp() {}

  @Override
  public void close() throws Exception {
    closeScanFetcher();
    closeStreamFetcher();
  }

  private ChangeEventRecords pollSplitRecords() throws InterruptedException, SQLException {
    Iterator<SourceRecords> dataIt = null;
    if (this.currentFetcher == null) {
      if (this.streamSplits.size() > 0) {
        System.out.println("提交submitStreamSplit");
        YashanDBStreamSplit nextSplit = this.streamSplits.poll();
        this.submitStreamSplit(nextSplit);
      } else {
        LOG.info("No available split to read.");
      }

      if (this.currentFetcher != null) {
        dataIt = this.currentFetcher.pollSplitRecords();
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
        if (context.isHasAssignedStreamSplit()) {
          records = forNewAddedTableFinishedSplit(currentSplitId, dataIt);
          closeScanFetcher();
          closeStreamFetcher();
        } else {
          records = forRecords(dataIt);
          // TODO:
          //                    SnapshotSplit nextSplit = snapshotSplits.poll();
          //                    if (nextSplit != null) {
          //                        checkState(reusedScanFetcher != null);
          //                        submitSnapshotSplit(nextSplit);
          //                    } else {
          //                        closeScanFetcher();
          //                    }
        }
        return records;
      } else {
        return finishedSplit();
      }
    } else if (currentFetcher instanceof IncrementalSourceStreamFetcher) {
      // (3) switch to snapshot split reading if there are newly added snapshot splits
      dataIt = currentFetcher.pollSplitRecords();
      if (dataIt != null) {
        // TODO:
        System.out.println("source split reader 读取数据");
        // try to switch to read snapshot split if there are new added snapshot
        //                SnapshotSplit nextSplit = snapshotSplits.poll();
        //                if (nextSplit != null) {
        //                    closeStreamFetcher();
        //                    LOG.info("It's turn to switch next fetch reader to snapshot split
        // reader");
        //                    submitSnapshotSplit(nextSplit);
        //                }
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

  public boolean canAssignNextSplit() {
    return currentFetcher == null || currentFetcher.isFinished();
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
    if (currentFetcher instanceof IncrementalSourceScanFetcher) {
      final ChangeEventRecords finishedRecords =
          ChangeEventRecords.forSnapshotRecords(currentSplitId, dataIt);
      closeScanFetcher();
      return finishedRecords;
    } else {
      return ChangeEventRecords.forRecords(currentSplitId, dataIt);
    }
  }

  //    private void submitSnapshotSplit(SnapshotSplit snapshotSplit) {
  //        currentSplitId = snapshotSplit.splitId();
  //        currentFetcher = getScanFetcher();
  //        FetchTask<SourceSplitBase> fetchTask = dataSourceDialect.createFetchTask(snapshotSplit);
  //        ((AbstractScanFetchTask) fetchTask).setSnapshotPhaseHooks(snapshotHooks);
  //        currentFetcher.submitTask(fetchTask);
  //    }

  private void submitStreamSplit(YashanDBStreamSplit streamSplit) throws SQLException {
    currentSplitId = streamSplit.splitId();
    currentFetcher = getStreamFetcher();
    FetchTask<YashanDBSourceSplit> fetchTask = new YashanDBStreamFetchTask(streamSplit);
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
              new JdbcSourceFetchTaskContext(sourceConfig), subtaskId);
    }
    return reusedStreamFetcher;
  }

  private void closeScanFetcher() {
    if (reusedScanFetcher != null) {
      LOG.debug("Close snapshot reader {}", reusedScanFetcher.getClass().getCanonicalName());
      reusedScanFetcher.close();
      if (currentFetcher == reusedScanFetcher) {
        currentFetcher = null;
      }
      reusedScanFetcher = null;
    }
  }

  private void closeStreamFetcher() {
    if (reusedStreamFetcher != null) {
      LOG.debug("Close stream reader {}", reusedStreamFetcher.getClass().getCanonicalName());
      reusedStreamFetcher.close();
      if (currentFetcher == reusedStreamFetcher) {
        currentFetcher = null;
      }
      reusedStreamFetcher = null;
    }
  }
}
