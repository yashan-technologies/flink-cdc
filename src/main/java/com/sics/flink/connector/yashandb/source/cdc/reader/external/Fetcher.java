package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.sics.ystream.result.Position;
import java.util.Iterator;
import javax.annotation.Nullable;

/**
 * Increment and snapshot task fetcher.
 *
 * @param <T>
 * @param <Split>
 */
public interface Fetcher<T, Split> {

  /** Add to task to fetch, this should call only when the reader is idle. */
  void submitTask(FetchTask<Split> fetchTask);

  /**
   * Fetched records from data source. The method should return null when reaching the end of the
   * split, the empty {@link Iterator} will be returned if the data of split is on pulling.
   */
  @Nullable
  Iterator<T> pollSplitRecords() throws InterruptedException;

  /** Return the current fetch task is finished or not. */
  boolean isFinished();

  /** Close the client and releases all resources. */
  void close();

  Position getPosition();

  String getServerName();
}
