package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import com.sics.flink.connector.yashandb.source.cdc.split.StreamSplitTempConvert;
import java.util.Objects;

public class StreamPendingSplitsState extends PendingSplitsState {
  private final boolean isStreamSplitAssigned;
  private StreamSplitTempConvert.StreamSplitState streamSplit;

  public StreamPendingSplitsState(
      boolean isStreamSplitAssigned, StreamSplitTempConvert.StreamSplitState streamSplit) {
    this.isStreamSplitAssigned = isStreamSplitAssigned;
    this.streamSplit = streamSplit;
  }

  public boolean isStreamSplitAssigned() {
    return isStreamSplitAssigned;
  }

  public StreamSplitTempConvert.StreamSplitState getStreamSplit() {
    return streamSplit;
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

    if (isStreamSplitAssigned != that.isStreamSplitAssigned) {
      return false;
    }
    return Objects.equals(streamSplit, that.streamSplit);
  }

  @Override
  public int hashCode() {
    int result = (isStreamSplitAssigned ? 1 : 0);
    result = 31 * result + (streamSplit != null ? streamSplit.hashCode() : 0);
    return result;
  }

  @Override
  public String toString() {
    return "StreamPendingSplitsState{"
        + "isStreamSplitAssigned="
        + isStreamSplitAssigned
        + ", streamSplit="
        + streamSplit
        + '}';
  }
}
