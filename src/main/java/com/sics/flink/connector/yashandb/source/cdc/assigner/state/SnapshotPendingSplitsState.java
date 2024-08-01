package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.assigner.AssignerStatus;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import java.util.List;
import java.util.Map;

public class SnapshotPendingSplitsState extends PendingSplitsState {
  private static final long serialVersionUID = 1L;
  private List<TableId> tableIds;
  private List<YashanDBSnapshotSplit> snapshotSplitsCache;
  private Map<String, YashanDBSnapshotSplit> assignedSplits;
  private Map<String, YashanDBSnapshotSplit> finishedSplit;
  private Map<TableId, TableSchema> tableSchemaMap;
  private boolean isGenerateSplit;
  private AssignerStatus assignerStatus;
  private Long startScn1;

  private Long startScn2;

  public SnapshotPendingSplitsState(
      List<TableId> tableIds,
      List<YashanDBSnapshotSplit> snapshotSplitsCache,
      Map<String, YashanDBSnapshotSplit> assignedSplits,
      Map<String, YashanDBSnapshotSplit> finishedSplit,
      Map<TableId, TableSchema> tableSchemaMap,
      boolean isGenerateSplit,
      AssignerStatus assignerStatus,
      Long startScn1,
      Long startScn2) {
    this.tableIds = tableIds;
    this.snapshotSplitsCache = snapshotSplitsCache;
    this.assignedSplits = assignedSplits;
    this.finishedSplit = finishedSplit;
    this.tableSchemaMap = tableSchemaMap;
    this.isGenerateSplit = isGenerateSplit;
    this.assignerStatus = assignerStatus;
    this.startScn1 = startScn1;
    this.startScn2 = startScn2;
  }

  public List<TableId> getTableIds() {
    return tableIds;
  }

  public List<YashanDBSnapshotSplit> getSnapshotSplitsCache() {
    return snapshotSplitsCache;
  }

  public Map<String, YashanDBSnapshotSplit> getAssignedSplits() {
    return assignedSplits;
  }

  public Map<String, YashanDBSnapshotSplit> getFinishedSplit() {
    return finishedSplit;
  }

  public Map<TableId, TableSchema> getTableSchemaMap() {
    return tableSchemaMap;
  }

  public boolean isGenerateSplit() {
    return isGenerateSplit;
  }

  public AssignerStatus getAssignerStatus() {
    return assignerStatus;
  }

  public Long getStartScn1() {
    return startScn1;
  }

  public Long getStartScn2() {
    return startScn2;
  }

  @Override
  public String toString() {
    return "SnapshotPendingSplitsState{"
        + "tableIds="
        + tableIds
        + ", snapshotSplitsCache="
        + snapshotSplitsCache
        + ", assignedSplits="
        + assignedSplits
        + ", finishedSplit="
        + finishedSplit
        + ", tableSchemaMap="
        + tableSchemaMap
        + ", isGenerateSplit="
        + isGenerateSplit
        + ", assignerStatus="
        + assignerStatus
        + ", startScn1="
        + startScn1
        + ", startScn2="
        + startScn2
        + '}';
  }
}
