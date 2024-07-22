package com.sics.flink.connector.yashandb.split;

import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import javax.annotation.Nullable;

public class YashanDBSnapshotSplit extends SourceSplitBase {

  private final TableId tableId;
  private final TableSchema tableSchema;

  private final TableColumn splitColumn;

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
}
