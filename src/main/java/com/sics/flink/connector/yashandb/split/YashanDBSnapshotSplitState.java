package com.sics.flink.connector.yashandb.split;

public class YashanDBSnapshotSplitState extends SourceSplitState {

  public YashanDBSnapshotSplitState(YashanDBSnapshotSplit split) {
    super(split);
  }

  @Override
  public YashanDBSnapshotSplit toSourceSplit() {
    final YashanDBSnapshotSplit snapshotSplit = split.asSnapshotSplit();
    return new YashanDBSnapshotSplit(
        snapshotSplit.asSnapshotSplit().getTableId(),
        snapshotSplit.splitId(),
        snapshotSplit.getSplitKeyType(),
        snapshotSplit.getSplitStart(),
        snapshotSplit.getSplitEnd(),
        snapshotSplit.getTableSchemas());
  }
}
