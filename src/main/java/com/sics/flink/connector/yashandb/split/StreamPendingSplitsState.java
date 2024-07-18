package com.sics.flink.connector.yashandb.split;

import java.util.Objects;
import javax.annotation.Nullable;

public class StreamPendingSplitsState {
  private final boolean isStreamSplitAssigned;
  @Nullable transient byte[] serializedFormCache;

  public StreamPendingSplitsState(boolean isStreamSplitAssigned) {
    this.isStreamSplitAssigned = isStreamSplitAssigned;
  }

  public boolean isStreamSplitAssigned() {
    return isStreamSplitAssigned;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    StreamPendingSplitsState that = (StreamPendingSplitsState) o;
    return isStreamSplitAssigned == that.isStreamSplitAssigned;
  }

  @Override
  public int hashCode() {
    return Objects.hash(isStreamSplitAssigned);
  }

  @Override
  public String toString() {
    return "StreamPendingSplitsState{" + "isStreamSplitAssigned=" + isStreamSplitAssigned + '}';
  }

  @Nullable
  public byte[] getSerializedFormCache() {
    return serializedFormCache;
  }

  public void setSerializedFormCache(@Nullable byte[] serializedFormCache) {
    this.serializedFormCache = serializedFormCache;
  }
}
