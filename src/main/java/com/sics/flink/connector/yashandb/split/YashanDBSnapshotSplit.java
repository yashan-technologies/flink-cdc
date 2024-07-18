package com.sics.flink.connector.yashandb.split;

import com.sics.ystream.metadata.TableId;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.types.logical.RowType;

public class YashanDBSnapshotSplit extends YashanDBSourceSplit {

  private final TableId tableId;
  private final RowType splitKeyType;
  private final Map<TableId, TableChange> tableSchemas;

  @Nullable private final Object[] splitStart;
  @Nullable private final Object[] splitEnd;
  /** The high watermark is not null when the split read finished. */
  @Nullable transient byte[] serializedFormCache;

  public YashanDBSnapshotSplit(
      TableId tableId,
      String splitId,
      RowType splitKeyType,
      Object[] splitStart,
      Object[] splitEnd,
      Map<TableId, TableChange> tableSchemas) {
    super(splitId);
    this.tableId = tableId;
    this.splitKeyType = splitKeyType;
    this.splitStart = splitStart;
    this.splitEnd = splitEnd;
    this.tableSchemas = tableSchemas;
  }

  public TableId getTableId() {
    return tableId;
  }

  public RowType getSplitKeyType() {
    return splitKeyType;
  }

  public Map<TableId, TableChange> getTableSchemas() {
    return tableSchemas;
  }

  @Nullable
  public Object[] getSplitStart() {
    return splitStart;
  }

  @Nullable
  public Object[] getSplitEnd() {
    return splitEnd;
  }
}
