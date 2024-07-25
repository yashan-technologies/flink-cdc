package com.sics.flink.connector.yashandb.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import java.util.Map;

public class YashanDBStreamSplitState extends SourceSplitState {
  private final Map<TableId, TableSchema> tableSchemas;
  private final String startScn;

  public YashanDBStreamSplitState(YashanDBStreamSplit split) {
    super(split);
    this.startScn = split.getStartScn();
    this.tableSchemas = split.getTableSchemas();
  }

  @Override
  public YashanDBStreamSplit toSourceSplit() {
    YashanDBStreamSplit yashanDBStreamSplit = this.split.asStreamSplit();
    return new YashanDBStreamSplit(
        yashanDBStreamSplit.splitId,
        yashanDBStreamSplit.getStartScn(),
        yashanDBStreamSplit.getTableSchemas(),
        yashanDBStreamSplit.getFinishedSnapshotSplit());
  }
}
