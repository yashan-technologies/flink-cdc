package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.assigner.AssignerStatus;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class SnapshotPendingSplitsState extends PendingSplitsState {
  private static final long serialVersionUID = 1L;
  private final List<TableId> tableIds;
  private final List<YashanDBSnapshotSplit> snapshotSplitsCache;
  private final Map<String, YashanDBSnapshotSplit> assignedSplits;
  private final Map<String, YashanDBSnapshotSplit> finishedSplit;
  private final Map<TableId, TableSchema> tableSchemaMap;
  private final boolean isGenerateSplit;
  private final AssignerStatus assignerStatus;
  private final Long startScn1;

  private final Long startScn2;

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
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    SnapshotPendingSplitsState that = (SnapshotPendingSplitsState) o;

    if (isGenerateSplit != that.isGenerateSplit) {
      return false;
    }
    if (!Objects.equals(tableIds, that.tableIds)) {
      return false;
    }
    if (!Objects.equals(snapshotSplitsCache, that.snapshotSplitsCache)) {
      return false;
    }
    if (!Objects.equals(assignedSplits, that.assignedSplits)) {
      return false;
    }
    if (!Objects.equals(finishedSplit, that.finishedSplit)) {
      return false;
    }
    if (!Objects.equals(tableSchemaMap, that.tableSchemaMap)) {
      return false;
    }
    if (assignerStatus != that.assignerStatus) {
      return false;
    }
    if (!Objects.equals(startScn1, that.startScn1)) {
      return false;
    }
    return Objects.equals(startScn2, that.startScn2);
  }

  @Override
  public int hashCode() {
    int result = tableIds != null ? tableIds.hashCode() : 0;
    result = 31 * result + (snapshotSplitsCache != null ? snapshotSplitsCache.hashCode() : 0);
    result = 31 * result + (assignedSplits != null ? assignedSplits.hashCode() : 0);
    result = 31 * result + (finishedSplit != null ? finishedSplit.hashCode() : 0);
    result = 31 * result + (tableSchemaMap != null ? tableSchemaMap.hashCode() : 0);
    result = 31 * result + (isGenerateSplit ? 1 : 0);
    result = 31 * result + (assignerStatus != null ? assignerStatus.hashCode() : 0);
    result = 31 * result + (startScn1 != null ? startScn1.hashCode() : 0);
    result = 31 * result + (startScn2 != null ? startScn2.hashCode() : 0);
    return result;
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
