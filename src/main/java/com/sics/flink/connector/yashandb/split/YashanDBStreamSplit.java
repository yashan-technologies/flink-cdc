package com.sics.flink.connector.yashandb.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

public class YashanDBStreamSplit extends SourceSplitBase {
  private static final long serialVersionUID = 1L;
  private final String startScn;
  private final Map<TableId, TableSchema> tableSchemas;
  @Nullable transient byte[] serializedFormCache;
  private List<YashanDBSnapshotSplit> finishedSnapshotSplit;

  public YashanDBStreamSplit(
      String splitId,
      String startScn,
      Map<TableId, TableSchema> tableSchemas,
      List<YashanDBSnapshotSplit> finishedSnapshotSplit) {
    super(splitId);
    this.startScn = startScn;
    this.tableSchemas = tableSchemas;
    this.finishedSnapshotSplit = finishedSnapshotSplit;
  }

  public List<YashanDBSnapshotSplit> getFinishedSnapshotSplit() {
    return finishedSnapshotSplit;
  }

  public String getStartScn() {
    return startScn;
  }

  public Map<TableId, TableSchema> getTableSchemas() {
    return tableSchemas;
  }

  @Nullable
  public byte[] getSerializedFormCache() {
    return serializedFormCache;
  }

  public void setSerializedFormCache(@Nullable byte[] serializedFormCache) {
    this.serializedFormCache = serializedFormCache;
  }
}
