package com.sics.flink.connector.yashandb.source.cdc.split;

import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import javax.annotation.Nullable;

public class YashanDBSnapshotSplit extends SourceSplitBase {
  private static final long serialVersionUID = 1L;

  private final TableId tableId;
  private final TableSchema tableSchema;

  private final TableColumn splitColumn;
  private boolean isReadFinished = false;
  private Long flashbackScn;

  @Nullable private final Object splitStart;
  @Nullable private final Object splitEnd;
  /** The high watermark is not null when the split read finished. */
  @Nullable transient byte[] serializedFormCache;

  public YashanDBSnapshotSplit(
      TableId tableId,
      String splitId,
      TableColumn splitColumn,
      Object splitStart,
      Object splitEnd,
      TableSchema tableSchema) {
    super(splitId);
    this.tableId = tableId;
    this.splitColumn = splitColumn;
    this.splitStart = splitStart;
    this.splitEnd = splitEnd;
    this.tableSchema = tableSchema;
  }

  public boolean isSnapshotReadFinished() {
    return isReadFinished;
  }

  public void setReadFinished(boolean readFinished) {
    isReadFinished = readFinished;
  }

  public Long getFlashbackScn() {
    return flashbackScn;
  }

  public void setFlashbackScn(Long flashbackScn) {
    this.flashbackScn = flashbackScn;
  }

  public TableId getTableId() {
    return tableId;
  }

  public TableColumn getSplitColumn() {
    return splitColumn;
  }

  public TableSchema getTableSchema() {
    return tableSchema;
  }

  @Nullable
  public Object getSplitStart() {
    return splitStart;
  }

  @Nullable
  public Object getSplitEnd() {
    return splitEnd;
  }

  @Override
  public String toString() {
    return "YashanDBSnapshotSplit{"
        + "tableId="
        + tableId
        + ", tableSchema="
        + tableSchema
        + ", splitColumn="
        + splitColumn
        + ", splitStart="
        + splitStart
        + ", splitEnd="
        + splitEnd
        + '}';
  }
}
