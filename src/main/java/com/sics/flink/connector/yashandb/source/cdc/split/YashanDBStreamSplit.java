package com.sics.flink.connector.yashandb.source.cdc.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.ystream.result.Position;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

public class YashanDBStreamSplit extends SourceSplitBase {
  private static final long serialVersionUID = 1L;
  /** 第一次启动使用的scn. */
  private final Long startScn1;
  /** scn故障恢复和初始化的点位。 */
  private Position position;

  private String serverName;
  private final Map<TableId, TableSchema> tableSchemas;
  @Nullable transient byte[] serializedFormCache;
  private volatile boolean isFirstStart;
  private List<YashanDBSnapshotSplit> finishedSnapshotSplit;

  public YashanDBStreamSplit(
      String splitId,
      Long startScn1,
      Position position,
      String serverName,
      Map<TableId, TableSchema> tableSchemas,
      List<YashanDBSnapshotSplit> finishedSnapshotSplit,
      boolean isFirstStart) {
    super(splitId);
    this.startScn1 = startScn1;
    this.position = position;
    this.tableSchemas = tableSchemas;
    this.finishedSnapshotSplit = finishedSnapshotSplit;
    this.serverName = serverName;
    this.isFirstStart = isFirstStart;
  }

  public YashanDBStreamSplit(
      String splitId,
      Long startScn1,
      Position position,
      String serverName,
      Map<TableId, TableSchema> tableSchemas,
      List<YashanDBSnapshotSplit> finishedSnapshotSplit) {
    this(splitId, startScn1, position, serverName, tableSchemas, finishedSnapshotSplit, true);
  }

  public List<YashanDBSnapshotSplit> getFinishedSnapshotSplit() {
    return finishedSnapshotSplit;
  }

  public Long getStartScn1() {
    return startScn1;
  }

  public Position getPosition() {
    return position;
  }

  public Map<TableId, TableSchema> getTableSchemas() {
    return tableSchemas;
  }

  public boolean isFirstStart() {
    return isFirstStart;
  }

  public void setFirstStart(boolean firstStart) {
    isFirstStart = firstStart;
  }

  public String getServerName() {
    return serverName;
  }

  public void setServerName(String serverName) {
    this.serverName = serverName;
  }

  public void setPosition(Position position) {
    this.position = position;
  }

  @Nullable
  public byte[] getSerializedFormCache() {
    return serializedFormCache;
  }

  public void setSerializedFormCache(@Nullable byte[] serializedFormCache) {
    this.serializedFormCache = serializedFormCache;
  }

  @Override
  public String toString() {
    return "YashanDBStreamSplit{"
        + "startScn1="
        + startScn1
        + ", position="
        + position
        + ", serverName='"
        + serverName
        + '\''
        + ", tableSchemas="
        + tableSchemas
        + ", serializedFormCache="
        + Arrays.toString(serializedFormCache)
        + ", isFirstStart="
        + isFirstStart
        + ", finishedSnapshotSplit="
        + finishedSnapshotSplit
        + '}';
  }
}
