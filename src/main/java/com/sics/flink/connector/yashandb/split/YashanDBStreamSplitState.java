package com.sics.flink.connector.yashandb.split;

import com.sics.ystream.metadata.TableId;
import java.util.Map;
import org.apache.flink.table.catalog.TableChange;

public class YashanDBStreamSplitState extends SourceSplitState {
  private final Map<TableId, TableChange> tableSchemas;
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
        yashanDBStreamSplit.getTableSchemas());
  }
}
