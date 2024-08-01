package com.sics.flink.connector.yashandb.source.cdc.split;

public class YashanDBStreamSplitState extends SourceSplitState {

  public YashanDBStreamSplitState(YashanDBStreamSplit split) {
    super(split);
  }

  @Override
  public YashanDBStreamSplit toSourceSplit() {
    YashanDBStreamSplit yashanDBStreamSplit = this.split.asStreamSplit();
    return new YashanDBStreamSplit(
        yashanDBStreamSplit.splitId,
        yashanDBStreamSplit.getStartScn1(),
        yashanDBStreamSplit.getPosition(),
        yashanDBStreamSplit.getServerName(),
        yashanDBStreamSplit.getTableSchemas(),
        yashanDBStreamSplit.getFinishedSnapshotSplit());
  }
}
