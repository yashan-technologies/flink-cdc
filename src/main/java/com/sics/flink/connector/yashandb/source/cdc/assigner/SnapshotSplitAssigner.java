package com.sics.flink.connector.yashandb.source.cdc.assigner;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.assigner.splitter.YashanDBChunkSplitter;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.SnapshotPendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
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
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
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
  private final int currentParallelism;
  private AssignerStatus assignerStatus;

  /**
   * 1. 查currScn 作为 scn0 2. 查主库活跃事务的最小start scn作为scn1，如果没有，则scn1 = scn0. 3. 查currScn作为 scn2 4.
   * scn1创建ystream，API第一次启动时，lastposition设为 scn2 + 1，并且要在Checkpoint记录这个lastposition 5. scn2用来闪回查询
   */
  private Long startScn1;

  private Long startScn2;

  public SnapshotSplitAssigner(YashanDBSourceConfig sourceConfig, int currentParallelism) {
    this.sourceConfig = sourceConfig;
    this.currentParallelism = currentParallelism;
    assignerStatus = AssignerStatus.INITIAL_ASSIGNING;
    this.tableIds = new ArrayList<>();
  }

  public SnapshotSplitAssigner(
      YashanDBSourceConfig sourceConfig,
      int currentParallelism,
      SnapshotPendingSplitsState checkpoint) {
    this(
        sourceConfig,
        currentParallelism,
        checkpoint.getTableIds(),
        checkpoint.getSnapshotSplitsCache(),
        checkpoint.getAssignedSplits(),
        checkpoint.getTableSchemaMap(),
        checkpoint.getAssignerStatus(),
        checkpoint.getFinishedSplit(),
        checkpoint.isGenerateSplit(),
        checkpoint.getStartScn1(),
        checkpoint.getStartScn2());
  }

  private SnapshotSplitAssigner(
      YashanDBSourceConfig sourceConfig,
      int currentParallelism,
      List<TableId> tableIds,
      List<YashanDBSnapshotSplit> snapshotSplitsCache,
      Map<String, YashanDBSnapshotSplit> assignedSplits,
      Map<TableId, TableSchema> tableSchemas,
      AssignerStatus assignerStatus,
      Map<String, YashanDBSnapshotSplit> finishedSplit,
      boolean isGenerateSplit,
      Long startScn1,
      Long startScn2) {
    this.sourceConfig = sourceConfig;
    this.currentParallelism = currentParallelism;
    this.tableIds = tableIds;
    this.snapshotSplitsCache = snapshotSplitsCache;
    // When job restore from savepoint, sort the existing tables and newly added tables
    // to let enumerator only send newly added tables' StreamSplitMetaEvent
    this.assignedSplits = assignedSplits;
    this.tableSchemaMap = tableSchemas;
    this.assignerStatus = assignerStatus;
    this.finishedSplit = finishedSplit;
    this.isGenerateSplit = isGenerateSplit;
    this.startScn1 = startScn1;
    this.startScn2 = startScn2;
  }

  @Override
  public void open() throws SQLException {
    LOG.info("snapshot open, start query chunk and current scn");
    chunkSplitter = new YashanDBChunkSplitter(sourceConfig);
    connection = YashanDBQueryUtils.createConnecion(sourceConfig);
    startScn1 = YashanDBQueryUtils.currentRedoLogScn(connection);
    Long oldTransactionStartScn1 = YashanDBQueryUtils.queryOldTransactionStartScn(connection);
    Long oldTransactionStartScn2 = YashanDBQueryUtils.queryOldTransactionStartScn(connection);
    try {
      TimeUnit.SECONDS.sleep(3);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new FlinkRuntimeException(
          "Interrupted in query earliestActiveTxnScn and current Scn2.");
    }
    startScn1 =
        calculateEarliestActiveTxnScn(startScn1, oldTransactionStartScn1, oldTransactionStartScn2);
    startScn2 = YashanDBQueryUtils.currentRedoLogScn(connection);
    LOG.info("query scn finish, start scn1:{}, start scn2:{}. ", startScn1, startScn2);
    List<String> tableList = sourceConfig.getTableList();
    List<String> schemaList = sourceConfig.getSchemaList();
    if (tableList != null && !tableList.isEmpty()) {
      tableIds = discoveryAndCheckTable(tableList);
    } else {
      if (schemaList == null || schemaList.isEmpty()) {
        throw new FlinkRuntimeException("schema and table list is null");
      } else {
        tableIds = discoverySchema(schemaList);
      }
    }
  }

  private Long calculateEarliestActiveTxnScn(Long st, @Nullable Long e1, @Nullable Long e2) {
    // 选择3个值当中的最小值
    Long res = st;
    if (e1 != null) {
      res = res.compareTo(e1) < 0 ? res : e1;
    }
    if (e2 != null) {
      res = res.compareTo(e2) < 0 ? res : e2;
    }
    return res;
  }

  private List<TableId> discoverySchema(List<String> schemaList) {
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
      LOG.info("start generate snapshot split for table size:{}", tableIds.size());
      Iterator<TableId> iterator = tableIds.iterator();
      while (iterator.hasNext()) {
        TableId tableId = iterator.next();
        List<YashanDBSnapshotSplit> snapshotSplits = chunkSplitter.generateSplit(tableId);
        for (YashanDBSnapshotSplit snapshotSplit : snapshotSplits) {
          snapshotSplit.setFlashbackScn(startScn2);
          snapshotSplitsCache.add(snapshotSplit);
        }
        tableSchemaMap.put(tableId, snapshotSplits.get(0).getTableSchema());
        iterator.remove();
      }
      LOG.info(
          "generate split snapshot split have been finished, snapshot split size: {}",
          snapshotSplitsCache.size());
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

  public Map<TableId, TableSchema> getTableSchemaMap() {
    return tableSchemaMap;
  }

  @Override
  public boolean waitingForFinishedSplits() {
    return !allSnapshotSplitsFinished();
  }

  @Override
  public void onFinishedSplits(Map<String, YashanDBSnapshotSplit> splitBaseMap) {
    this.finishedSplit.putAll(splitBaseMap);
    // 全部snapshot split已经结束，切换状态到 INITIAL_ASSIGNING -> INITIAL_ASSIGNING_FINISHED
    if (allSnapshotSplitsFinished() && AssignerStatus.isAssigningSnapshotSplits(assignerStatus)) {
      // 此状态告知hybrid split assigner已经可以发派stream split了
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

  public Long getStartScn1() {
    return startScn1;
  }

  public Long getStartScn2() {
    return startScn2;
  }

  @Override
  public PendingSplitsState snapshotState(long checkpointId) {
    return new SnapshotPendingSplitsState(
        tableIds,
        snapshotSplitsCache,
        assignedSplits,
        finishedSplit,
        tableSchemaMap,
        isGenerateSplit,
        assignerStatus,
        startScn1,
        startScn2);
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    // we have waited for at-least one complete checkpoint after all snapshot-splits are
    // finished, then we can mark snapshot assigner as finished.
    if (allSnapshotSplitsFinished()) {
      assignerStatus = assignerStatus.onFinish();
      LOG.info("Snapshot split assigner is turn into finished status.");
    }
  }

  @Override
  public AssignerStatus getAssignerStatus() {
    return assignerStatus;
  }

  @Override
  public void onStreamSplitUpdated() {
    assignerStatus = assignerStatus.onStreamSplitUpdated();
  }

  @Override
  public void close() throws SQLException {
    connection.close();
  }
}
