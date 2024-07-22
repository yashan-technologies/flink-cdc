package com.sics.flink.connector.yashandb.source.assigner;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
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
  private boolean isGenerateSplit = false;

  public SnapshotSplitAssigner(YashanDBSourceConfig sourceConfig) {
    this.sourceConfig = sourceConfig;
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
      for (TableId tableId : tableIds) {
        List<YashanDBSnapshotSplit> snapshotSplits = chunkSplitter.generateSplit(tableId);
        snapshotSplitsCache.addAll(snapshotSplits);
      }
      isGenerateSplit = true;
      return getNext();
    }
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return false;
  }

  @Override
  public boolean noMoreSplits() {
    return snapshotSplitsCache.isEmpty();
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
    return null;
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {}

  @Override
  public AssignerStatus getAssignerStatus() {
    return null;
  }

  @Override
  public void startAssignNewlyAddedTables() {}

  @Override
  public void onStreamSplitUpdated() {}

  @Override
  public void close() throws SQLException {
    connection.close();
  }
}
