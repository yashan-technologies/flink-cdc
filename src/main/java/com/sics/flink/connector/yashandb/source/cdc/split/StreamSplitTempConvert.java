package com.sics.flink.connector.yashandb.source.cdc.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.ystream.result.LogPosition;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.SystemChangeNumber;
import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

public class StreamSplitTempConvert {

  public static PositionState of(Position position) {
    return new PositionState(
        position.getCommitScn().getScn(),
        position.getLogPosition().getInstanceId(),
        position.getLogPosition().getGroupLsn(),
        position.getLogPosition().getGroupOffset(),
        position.getLogPosition().getBatchRowId());
  }

  public static Position of(PositionState positionState) {
    return new Position(
        new SystemChangeNumber(positionState.scn),
        new LogPosition(
            positionState.instanceId,
            positionState.groupLsn,
            positionState.groupOffset,
            positionState.batchRowId));
  }

  public static StreamSplitState of(YashanDBStreamSplit streamSplit) {
    return new StreamSplitState(
        streamSplit.splitId(),
        streamSplit.getStartScn1(),
        of(streamSplit.getPosition()),
        streamSplit.getServerName(),
        streamSplit.getTableSchemas(),
        streamSplit.getSerializedFormCache(),
        streamSplit.isFirstStart(),
        streamSplit.getFinishedSnapshotSplit());
  }

  public static YashanDBStreamSplit of(StreamSplitState streamSplitState) {
    return new YashanDBStreamSplit(
        streamSplitState.splitId,
        streamSplitState.startScn1,
        of(streamSplitState.position),
        streamSplitState.serverName,
        streamSplitState.tableSchemas,
        streamSplitState.finishedSnapshotSplit,
        streamSplitState.isFirstStart);
  }

  public static class PositionState implements Serializable {
    private long scn;
    private byte instanceId;
    private long groupLsn;
    private int groupOffset;
    private int batchRowId;

    public PositionState(
        long scn, byte instanceId, long groupLsn, int groupOffset, int batchRowId) {
      this.scn = scn;
      this.instanceId = instanceId;
      this.groupLsn = groupLsn;
      this.groupOffset = groupOffset;
      this.batchRowId = batchRowId;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }

      PositionState that = (PositionState) o;

      if (scn != that.scn) {
        return false;
      }
      if (instanceId != that.instanceId) {
        return false;
      }
      if (groupLsn != that.groupLsn) {
        return false;
      }
      if (groupOffset != that.groupOffset) {
        return false;
      }
      return batchRowId == that.batchRowId;
    }

    @Override
    public int hashCode() {
      int result = (int) (scn ^ (scn >>> 32));
      result = 31 * result + (int) instanceId;
      result = 31 * result + (int) (groupLsn ^ (groupLsn >>> 32));
      result = 31 * result + groupOffset;
      result = 31 * result + batchRowId;
      return result;
    }
  }

  public static class StreamSplitState implements Serializable {
    private static final long serialVersionUID = 1L;
    protected final String splitId;

    /** 第一次启动使用的scn. */
    private final Long startScn1;
    /** scn故障恢复和初始化的点位。 */
    private PositionState position;

    private String serverName;
    private final Map<TableId, TableSchema> tableSchemas;
    @Nullable transient byte[] serializedFormCache;
    private volatile boolean isFirstStart = true;
    private List<YashanDBSnapshotSplit> finishedSnapshotSplit;

    public StreamSplitState(
        String splitId,
        Long startScn1,
        PositionState position,
        String serverName,
        Map<TableId, TableSchema> tableSchemas,
        @Nullable byte[] serializedFormCache,
        boolean isFirstStart,
        List<YashanDBSnapshotSplit> finishedSnapshotSplit) {
      this.splitId = splitId;
      this.startScn1 = startScn1;
      this.position = position;
      this.serverName = serverName;
      this.tableSchemas = tableSchemas;
      this.serializedFormCache = serializedFormCache;
      this.isFirstStart = isFirstStart;
      this.finishedSnapshotSplit = finishedSnapshotSplit;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }

      StreamSplitState that = (StreamSplitState) o;

      if (isFirstStart != that.isFirstStart) {
        return false;
      }
      if (!Objects.equals(splitId, that.splitId)) {
        return false;
      }
      if (!Objects.equals(startScn1, that.startScn1)) {
        return false;
      }
      if (!Objects.equals(position, that.position)) {
        return false;
      }
      if (!Objects.equals(serverName, that.serverName)) {
        return false;
      }
      if (!Objects.equals(tableSchemas, that.tableSchemas)) {
        return false;
      }
      if (!Arrays.equals(serializedFormCache, that.serializedFormCache)) {
        return false;
      }
      return Objects.equals(finishedSnapshotSplit, that.finishedSnapshotSplit);
    }

    @Override
    public int hashCode() {
      int result = splitId != null ? splitId.hashCode() : 0;
      result = 31 * result + (startScn1 != null ? startScn1.hashCode() : 0);
      result = 31 * result + (position != null ? position.hashCode() : 0);
      result = 31 * result + (serverName != null ? serverName.hashCode() : 0);
      result = 31 * result + (tableSchemas != null ? tableSchemas.hashCode() : 0);
      result = 31 * result + Arrays.hashCode(serializedFormCache);
      result = 31 * result + (isFirstStart ? 1 : 0);
      result = 31 * result + (finishedSnapshotSplit != null ? finishedSnapshotSplit.hashCode() : 0);
      return result;
    }
  }
}
