package com.sics.flink.connector.yashandb.source.assigner;

import static com.sics.flink.connector.yashandb.source.assigner.AssignerStatus.isAssigningSnapshotSplits;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.assigner.splitter.YashanDBChunkSplitter;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SnapshotSplitAssigner implements SplitAssigner {

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotSplitAssigner.class);
  private YashanDBChunkSplitter chunkSplitter;
  private YashanDBSourceConfig sourceConfig;
  private List<TableId> tableIds;
  private Connection connection;
  private List<YashanDBSnapshotSplit> snapshotSplitsCache = new ArrayList<>();
  private Map<String, YashanDBSnapshotSplit> assignedSplits = new HashMap<>();
  private Map<String, YashanDBSnapshotSplit> finishedSplit = new HashMap<>();
  private Map<TableId, TableSchema> tableSchemaMap = new HashMap<>();
  private boolean isGenerateSplit = false;
  private boolean isFinished = false;
  private final int currentParallelism;
  private AssignerStatus assignerStatus;

  public SnapshotSplitAssigner(YashanDBSourceConfig sourceConfig, int currentParallelism) {
    this.sourceConfig = sourceConfig;
    this.currentParallelism = currentParallelism;
    assignerStatus = AssignerStatus.INITIAL_ASSIGNING;
  }

  @Override
  public void open() throws SQLException {
    chunkSplitter = new YashanDBChunkSplitter(sourceConfig);
    connection = YashanDBQueryUtils.createConnecion(sourceConfig);
    List<String> tableList = sourceConfig.getTableList();
    List<String> schemaList = sourceConfig.getSchemaList();
    if (tableList != null && !tableList.isEmpty()) {
      tableIds = discoveryAndCheckTable(tableList);
    } else {
      if (schemaList.isEmpty()) {
        throw new FlinkRuntimeException("schema and table list is null");
      } else {
        tableIds = discoverySchema(schemaList);
      }
    }
  }

  private List<TableId> discoverySchema(List<String> schemaList) throws SQLException {
    // 查询并检查表是否加补充日志
    return YashanDBQueryUtils.queryTableFromSchema(connection, schemaList);
  }

  private List<TableId> discoveryAndCheckTable(List<String> tableList) {
    // 查询并检查表是否加补充日志
    List<TableId> tableIds1 = new ArrayList<>();
    tableList.forEach(
        s -> {
          String[] split = s.split("\\.");
          tableIds1.add(new TableId(split[0], split[1]));
        });
    return tableIds1;
  }

  @Override
  public Optional<SourceSplitBase> getNext() {
    if (!snapshotSplitsCache.isEmpty()) {
      Iterator<YashanDBSnapshotSplit> iterator = snapshotSplitsCache.iterator();
      YashanDBSnapshotSplit snapshotSplit = iterator.next();
      iterator.remove();
      assignedSplits.put(snapshotSplit.splitId(), snapshotSplit);
      return Optional.of(snapshotSplit);
    } else {
      if (isGenerateSplit) {
        return Optional.empty();
      }
      Iterator<TableId> iterator = tableIds.iterator();
      while (iterator.hasNext()) {
        TableId tableId = iterator.next();
        List<YashanDBSnapshotSplit> snapshotSplits = chunkSplitter.generateSplit(tableId);
        snapshotSplitsCache.addAll(snapshotSplits);
        tableSchemaMap.put(tableId, snapshotSplits.get(0).getTableSchema());
        iterator.remove();
      }
      System.out.println("生成split已经结束,table 应该为0，实际为：" + tableIds.size());
      isGenerateSplit = true;
      return getNext();
    }
  }

  @Override
  public List<YashanDBSnapshotSplit> getFinishedSplit() {
    if (waitingForFinishedSplits()) {
      LOG.error(
          "The assigner is not ready to offer finished split information, this should not be called");
      throw new FlinkRuntimeException(
          "The assigner is not ready to offer finished split information, this should not be called");
    }
    return new ArrayList<>(finishedSplit.values());
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return !allSnapshotSplitsFinished();
  }

  @Override
  public void onSplitFinished(Map<String, YashanDBSnapshotSplit> splitBaseMap) {
    this.finishedSplit.putAll(splitBaseMap);
    if (allSnapshotSplitsFinished() && isAssigningSnapshotSplits(assignerStatus)) {
      assignerStatus = assignerStatus.onFinish();
    }
  }

  @Override
  public boolean noMoreSplits() {
    return snapshotSplitsCache.isEmpty() && tableIds.isEmpty();
  }

  private boolean allSnapshotSplitsFinished() {
    return noMoreSplits() && assignedSplits.size() == finishedSplit.size();
  }

  @Override
  public void addSplits(Collection<SourceSplitBase> splits) {

    for (SourceSplitBase split : splits) {
      snapshotSplitsCache.add(split.asSnapshotSplit());
      // we should remove the add-backed splits from the assigned list,
      // because they are failed
      assignedSplits.remove(split.splitId());
    }
  }

  @Override
  public StreamPendingSplitsState snapshotState(long checkpointId) {
    System.out.println("snapshot assign checkpoint");
    return null;
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    // we have waited for at-least one complete checkpoint after all snapshot-splits are
    // finished, then we can mark snapshot assigner as finished.
    System.out.println("snapshot assign checkpoint");
  }

  @Override
  public AssignerStatus getAssignerStatus() {
    return assignerStatus;
  }

  @Override
  public void startAssignNewlyAddedTables() {
    System.out.println("startAssignNewlyAddedTables , assign status:" + assignerStatus);
    assignerStatus = assignerStatus.startAssignNewlyTables();
  }

  @Override
  public void onStreamSplitUpdated() {
    System.out.println("onStreamSplitUpdated , assign status:" + assignerStatus);
    assignerStatus = assignerStatus.onStreamSplitUpdated();
  }

  @Override
  public void close() throws SQLException {
    connection.close();
  }
}
