package com.sics.flink.connector.yashandb.source.cdc.assigner.splitter;

import javax.annotation.Nullable;

public class ChunkRange {
  private final @Nullable Object chunkStart;
  private final @Nullable Object chunkEnd;

  public ChunkRange(@Nullable Object chunkStart, @Nullable Object chunkEnd) {
    this.chunkStart = chunkStart;
    this.chunkEnd = chunkEnd;
  }

  @Nullable
  public Object getChunkStart() {
    return chunkStart;
  }

  @Nullable
  public Object getChunkEnd() {
    return chunkEnd;
  }
}
