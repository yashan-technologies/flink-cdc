package com.sics.flink.connector.yashandb.source;

import static com.sics.flink.connector.yashandb.source.cdc.assigner.AssignerStatus.isNewlyAddedAssigningSnapshotFinished;

import com.google.common.collect.Lists;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.source.cdc.assigner.HybridSplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.SplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsAckEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsReportEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.FinishedSnapshotSplitsRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.LatestFinishedSplitsNumberEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.LatestFinishedSplitsNumberRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitAssignedEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitMetaEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitMetaRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitUpdateAckEvent;
import com.sics.flink.connector.yashandb.source.cdc.event.StreamSplitUpdateRequestEvent;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 枚举的增量源枚举器接收拆分请求并将拆分分配给源. 存在于jobManager，TaskManager请求split并执行reader. */
public class YashanDBIncrementalSourceEnumerator
    implements SplitEnumerator<SourceSplitBase, PendingSplitsState> {

  private static final Logger LOG =
      LoggerFactory.getLogger(YashanDBIncrementalSourceEnumerator.class);
  private static final long CHECK_EVENT_INTERVAL = 30_000L;

  protected final SplitEnumeratorContext<SourceSplitBase> context;
  private final YashanDBSourceConfig sourceConfig;

  protected final SplitAssigner splitAssigner;

  // using TreeSet to prefer assigning stream split to task-0 for easier debug
  protected final TreeSet<Integer> readersAwaitingSplit;
  private List<List<YashanDBSnapshotSplit>> finishedSnapshotSplitMeta;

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
  public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
    if (sourceEvent instanceof FinishedSnapshotSplitsReportEvent) {
      LOG.info(
          "The enumerator receives finished split offsets {} from subtask {}.",
          sourceEvent,
          subtaskId);
      FinishedSnapshotSplitsReportEvent reportEvent =
          (FinishedSnapshotSplitsReportEvent) sourceEvent;
      Map<String, YashanDBSnapshotSplit> finishedOffsets = reportEvent.getFinishedOffsets();
      splitAssigner.onFinishedSplits(finishedOffsets);
      requestStreamSplitUpdateIfNeed();

      // send acknowledge event
      FinishedSnapshotSplitsAckEvent ackEvent =
          new FinishedSnapshotSplitsAckEvent(new ArrayList<>(finishedOffsets.keySet()));
      context.sendEventToSourceReader(subtaskId, ackEvent);
    } else if (sourceEvent instanceof StreamSplitMetaRequestEvent) {
      LOG.debug(
          "The enumerator receives request for stream split meta from subtask {}.", subtaskId);
      sendStreamMetaRequestEvent(subtaskId, (StreamSplitMetaRequestEvent) sourceEvent);
    } else if (sourceEvent instanceof LatestFinishedSplitsNumberRequestEvent) {
      LOG.info(
          "The enumerator receives request from subtask {} for the latest finished splits number after added newly tables. ",
          subtaskId);
      handleLatestFinishedSplitNumberRequest(subtaskId);
    } else if (sourceEvent instanceof StreamSplitUpdateAckEvent) {
      LOG.info(
          "The enumerator receives event that the streamSplit split has been updated from subtask {}. ",
          subtaskId);
      splitAssigner.onStreamSplitUpdated();
    } else if (sourceEvent instanceof StreamSplitAssignedEvent) {
      LOG.info(
          "The enumerator receives notice from subtask {} for the stream split assignment. ",
          subtaskId);
      this.streamSplitTaskId = subtaskId;
    }
  }

  private void handleLatestFinishedSplitNumberRequest(int subtaskId) {
    if (splitAssigner instanceof HybridSplitAssigner) {
      context.sendEventToSourceReader(
          subtaskId, new LatestFinishedSplitsNumberEvent(splitAssigner.getFinishedSplit().size()));
    }
  }

  private void sendStreamMetaRequestEvent(int subTask, StreamSplitMetaRequestEvent requestEvent) {
    // initialize once
    if (finishedSnapshotSplitMeta == null) {
      final List<YashanDBSnapshotSplit> finishedSnapshotSplitInfos =
          splitAssigner.getFinishedSplit();
      if (finishedSnapshotSplitInfos.isEmpty()) {
        LOG.error("The assigner offer empty finished split information, this should not happen");
        throw new FlinkRuntimeException(
            "The assigner offer empty finished split information, this should not happen");
      }
      finishedSnapshotSplitMeta =
          Lists.partition(finishedSnapshotSplitInfos, sourceConfig.getSplitMetaGroupSize());
    }
    final int requestMetaGroupId = requestEvent.getRequestMetaGroupId();
    final int totalFinishedSplitSizeOfReader = requestEvent.getTotalFinishedSplitSize();
    final int totalFinishedSplitSizeOfEnumerator = splitAssigner.getFinishedSplit().size();
    if (totalFinishedSplitSizeOfReader > totalFinishedSplitSizeOfEnumerator) {
      LOG.warn(
          "Total finished split size of subtask {} is {}, while total finished split size of enumerator is only {}. Try to truncate it",
          subTask,
          totalFinishedSplitSizeOfReader,
          totalFinishedSplitSizeOfEnumerator);
      StreamSplitMetaEvent metadataEvent =
          new StreamSplitMetaEvent(
              requestEvent.getSplitId(),
              requestMetaGroupId,
              null,
              totalFinishedSplitSizeOfEnumerator);
      context.sendEventToSourceReader(subTask, metadataEvent);
    } else if (finishedSnapshotSplitMeta.size() > requestMetaGroupId) {
      List<YashanDBSnapshotSplit> metaToSend = finishedSnapshotSplitMeta.get(requestMetaGroupId);
      StreamSplitMetaEvent metadataEvent =
          new StreamSplitMetaEvent(
              requestEvent.getSplitId(),
              requestMetaGroupId,
              metaToSend.stream().map(this::serialize).collect(Collectors.toList()),
              totalFinishedSplitSizeOfEnumerator);
      context.sendEventToSourceReader(subTask, metadataEvent);
    } else {
      throw new FlinkRuntimeException(
          String.format(
              "The enumerator received invalid request meta group id %s, the valid meta group id range is [0, %s]. Total finished split size of reader is %s, while the total finished split size of enumerator is %s.",
              requestMetaGroupId,
              finishedSnapshotSplitMeta.size() - 1,
              totalFinishedSplitSizeOfReader,
              totalFinishedSplitSizeOfEnumerator));
    }
  }

  public byte[] serialize(SourceSplitBase split) throws RuntimeException {
    if (split.isSnapshotSplit()) {
      // 序列化全量split
      // TODO:
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(split.asSnapshotSplit());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      return baos.toByteArray();
    } else {
      YashanDBStreamSplit streamSplit = split.asStreamSplit();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(streamSplit);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      byte[] bytes = baos.toByteArray();
      streamSplit.setSerializedFormCache(bytes);
      return bytes;
    }
  }

  @Override
  public void start() {
    // 启动增量源枚举器，用于流模式读取无界的source，持续运行发现机制，周期性检查split然后发送给reader
    try {
      splitAssigner.open();
    } catch (SQLException e) {
      throw new FlinkRuntimeException(e);
    }
    requestStreamSplitUpdateIfNeed();
    // 定时调用getRegisteredReader，并将返回结果交给syncWithReaders处理。
    this.context.callAsync(
        this::getRegisteredReader,
        this::syncWithReaders,
        CHECK_EVENT_INTERVAL,
        CHECK_EVENT_INTERVAL);
  }

  private void requestStreamSplitUpdateIfNeed() {
    if (isNewlyAddedAssigningSnapshotFinished(splitAssigner.getAssignerStatus())) {
      // If enumerator knows which reader is assigned stream split, just send to this reader,
      // nor sends to all registered readers.
      if (streamSplitTaskId != null) {
        LOG.info(
            "The enumerator requests subtask {} to update the stream split after newly added table.",
            streamSplitTaskId);
        context.sendEventToSourceReader(streamSplitTaskId, new StreamSplitUpdateRequestEvent());
      } else {
        for (int reader : getRegisteredReader()) {
          LOG.info(
              "The enumerator requests subtask {} to update the stream split after newly added table.",
              reader);
          context.sendEventToSourceReader(reader, new StreamSplitUpdateRequestEvent());
        }
      }
    }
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
    Map<Integer, List<SourceSplitBase>> assignments = new HashMap<>();
    int parallelism = context.currentParallelism();
    for (SourceSplitBase split : sourceSplits) {
      int owner = split.splitId().hashCode() % parallelism;
      assignments.computeIfAbsent(owner, K -> new ArrayList<>()).add(split);
    }
    context.assignSplits(new SplitsAssignment<>(assignments));
  }

  protected int[] getRegisteredReader() {
    return this.context.registeredReaders().keySet().stream().mapToInt(Integer::intValue).toArray();
  }

  protected void syncWithReaders(int[] subtaskIds, Throwable t) {
    if (t != null) {
      throw new FlinkRuntimeException("Failed to list obtain registered readers due to:", t);
    }
    // when the IncrementalSourceEnumerator restores or the communication failed between
    // IncrementalSourceEnumerator and JdbcIncrementalSourceReader, it may missed some
    // notification
    // event.
    // tell all JdbcIncrementalSourceReader(s) to report there finished but unacked splits.
    if (splitAssigner.waitingForFinishedSplits()) {
      for (int subtaskId : subtaskIds) {
        context.sendEventToSourceReader(subtaskId, new FinishedSnapshotSplitsRequestEvent());
      }
    }

    //    requestStreamSplitUpdateIfNeed();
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
      // 此reader请求split失败，退出，让其他reader继续申请
      if (!context.registeredReaders().containsKey(nextAwaiting)) {
        awaitingReader.remove();
        continue;
      }

      // 没有snapshot split并且nextAwaiting不是stream id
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
        requestStreamSplitUpdateIfNeed();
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
    System.out.println("addSplitsBack ");
    splitAssigner.addSplits(splits);
  }

  @Override
  public void addReader(int subtaskId) {
    // 仅增量不会执行
    requestStreamSplitUpdateIfNeed();
  }

  @Override
  public PendingSplitsState snapshotState(long checkpointId) throws Exception {
    return splitAssigner.snapshotState(checkpointId);
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) throws Exception {
    splitAssigner.notifyCheckpointComplete(checkpointId);
    // stream split may be available after checkpoint complete
    assignSplits();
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
