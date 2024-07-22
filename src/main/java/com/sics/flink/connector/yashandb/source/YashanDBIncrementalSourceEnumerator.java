package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.assigner.SplitAssigner;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 枚举的增量源枚举器接收拆分请求并将拆分分配给源. 存在于jobManager，TaskManager请求split并执行reader. */
public class YashanDBIncrementalSourceEnumerator
    implements SplitEnumerator<SourceSplitBase, StreamPendingSplitsState> {

  private static final Logger LOG =
      LoggerFactory.getLogger(YashanDBIncrementalSourceEnumerator.class);
  private static final long CHECK_EVENT_INTERVAL = 30_000L;

  protected final SplitEnumeratorContext<SourceSplitBase> context;
  private final YashanDBSourceConfig sourceConfig;

  protected final SplitAssigner splitAssigner;

  // using TreeSet to prefer assigning stream split to task-0 for easier debug
  protected final TreeSet<Integer> readersAwaitingSplit;
  //    private List<List<FinishedSnapshotSplitInfo>> finishedSnapshotSplitMeta;

  private Boundedness boundedness;

  @Nullable protected Integer streamSplitTaskId = null;

  public YashanDBIncrementalSourceEnumerator(
      SplitEnumeratorContext<SourceSplitBase> context,
      YashanDBSourceConfig sourceConfig,
      SplitAssigner splitAssigner,
      Boundedness boundedness) {
    this.context = context;
    this.sourceConfig = sourceConfig;
    this.splitAssigner = splitAssigner;
    this.readersAwaitingSplit = new TreeSet<>();
    this.boundedness = boundedness;
  }

  /**
   * 发现splits.
   *
   * @return
   */
  private List<SourceSplitBase> discoverSplits() {
    return new ArrayList<>();
  }

  @Override
  public void start() {
    // 启动增量源枚举器，用于流模式读取无界的source，持续运行发现机制，周期性检查split然后发送给reader
    try {
      splitAssigner.open();
    } catch (SQLException e) {
      throw new FlinkRuntimeException(e);
    }
    // 定时调用getRegisteredReader，并将返回结果交给syncWithReaders处理。
    this.context.callAsync(
        this::discoverSplits, this::syncWithReaders, CHECK_EVENT_INTERVAL, CHECK_EVENT_INTERVAL);
  }

  protected void syncWithReaders(List<SourceSplitBase> sourceSplits, Throwable t) {
    // TODO: 仅增量不会执行
    if (t != null) {
      throw new FlinkRuntimeException("Failed to list obtain registered readers due to:", t);
    }
    // 同步reader作用
    // when the IncrementalSourceEnumerator restores or the communication failed between
    // IncrementalSourceEnumerator and JdbcIncrementalSourceReader, it may missed some
    // notification
    // event.
    // tell all JdbcIncrementalSourceReader(s) to report there finished but unacked splits.
    //        Map<Integer, List<YashanDBSourceSplit>> assignments = new HashMap<>();
    //        int parallelism  = context.currentParallelism();
    //        for (YashanDBSourceSplit split : sourceSplits) {
    //            int owner = split.splitId().hashCode() % parallelism;
    //            assignments.computeIfAbsent(owner, K -> new ArrayList<>()).add(split);
    //        }
    //        context.assignSplits(new SplitsAssignment<>(assignments));
  }

  protected int[] getRegisteredReader() {
    return this.context.registeredReaders().keySet().stream().mapToInt(Integer::intValue).toArray();
  }

  @Override
  public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
    //         处理拆分请求。当具有给定子任务id的读取器调用时，将调用此方法
    if (!context.registeredReaders().containsKey(subtaskId)) {
      // reader failed between sending the request and now. skip this request.
      return;
    }

    readersAwaitingSplit.add(subtaskId);
    // 发派splits
    assignSplits();
  }

  private boolean shouldCloseIdleReader(int nextAwaiting) {
    // When no unassigned split anymore, Signal NoMoreSplitsEvent to awaiting reader in two
    // situations:
    // 1. When Set StartupMode = snapshot mode(also bounded), there's no more splits in the
    // assigner.
    // 2. When set scan.incremental.close-idle-reader.enabled = true, there's no more splits in
    // the assigner.
    return splitAssigner.noMoreSplits()
        && (boundedness == Boundedness.BOUNDED
            || (sourceConfig.isCloseIdleReaders()
                && streamSplitTaskId != null
                && streamSplitTaskId != (nextAwaiting)));
  }

  protected void assignSplits() {
    final Iterator<Integer> awaitingReader = readersAwaitingSplit.iterator();

    while (awaitingReader.hasNext()) {
      int nextAwaiting = awaitingReader.next();
      // if the reader that requested another split has failed in the meantime, remove
      // it from the list of waiting readers
      if (!context.registeredReaders().containsKey(nextAwaiting)) {
        awaitingReader.remove();
        continue;
      }

      if (shouldCloseIdleReader(nextAwaiting)) {
        // close idle readers when snapshot phase finished.
        context.signalNoMoreSplits(nextAwaiting);
        awaitingReader.remove();
        LOG.info("Close idle reader of subtask {}", nextAwaiting);
        continue;
      }

      Optional<SourceSplitBase> split = splitAssigner.getNext();
      if (split.isPresent()) {
        final SourceSplitBase sourceSplit = split.get();
        context.assignSplit(sourceSplit, nextAwaiting);
        if (sourceSplit instanceof YashanDBStreamSplit) {
          this.streamSplitTaskId = nextAwaiting;
        }
        awaitingReader.remove();
        LOG.info("Assign split {} to subtask {}", sourceSplit, nextAwaiting);
      } else {
        // there is no available splits by now, skip assigning
        // TODO: 需要处理什么？
        break;
      }
    }
  }

  @Override
  public void addSplitsBack(List<SourceSplitBase> splits, int subtaskId) {
    // 将拆分添加回拆分枚举器。只有当SourceReader发生故障，并且在最后一个成功的检查点之后分配了拆分时，才会发生这种情况。
    // SourceReader失败时会调用addSplitsBack()方法。SplitEnumerator应当收回已经被分配，
    // 但尚未被该SourceReader确认(acknowledged)的分片。
    LOG.debug("Incremental Source Enumerator adds splits back: {}", splits);
    Optional<SourceSplitBase> streamSplit =
        splits.stream().filter(SourceSplitBase::isStreamSplit).findAny();
    if (streamSplit.isPresent()) {
      LOG.info("The enumerator adds add stream split back: {}", streamSplit);
      this.streamSplitTaskId = null;
    }
    System.out.println("batch ");
    splitAssigner.addSplits(splits);
  }

  @Override
  public void addReader(int subtaskId) {
    // 仅增量不会执行
  }

  @Override
  public StreamPendingSplitsState snapshotState(long checkpointId) throws Exception {
    return splitAssigner.snapshotState(checkpointId);
  }

  @Override
  public void close() throws IOException {
    LOG.info("Closing enumerator...");
    try {
      splitAssigner.close();
    } catch (SQLException e) {
      throw new FlinkRuntimeException(e);
    }
  }
}
