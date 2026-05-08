package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import java.util.Objects;

public class HybridPendingSplitsState extends PendingSplitsState {
  private static final long serialVersionUID = 1L;
  private final SnapshotPendingSplitsState snapshotPendingSplitsState;
  private final StreamPendingSplitsState pendingSplitsState;

  public HybridPendingSplitsState(
      SnapshotPendingSplitsState snapshotPendingSplitsState,
      StreamPendingSplitsState pendingSplitsState) {
    this.snapshotPendingSplitsState = snapshotPendingSplitsState;
    this.pendingSplitsState = pendingSplitsState;
  }

  public SnapshotPendingSplitsState getSnapshotPendingSplitsState() {
    return snapshotPendingSplitsState;
  }

  public StreamPendingSplitsState getStreamPendingSplitsState() {
    return pendingSplitsState;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    HybridPendingSplitsState that = (HybridPendingSplitsState) o;

    if (!Objects.equals(snapshotPendingSplitsState, that.snapshotPendingSplitsState)) {
      return false;
    }
    return Objects.equals(pendingSplitsState, that.pendingSplitsState);
  }

  @Override
  public int hashCode() {
    int result = snapshotPendingSplitsState != null ? snapshotPendingSplitsState.hashCode() : 0;
    result = 31 * result + (pendingSplitsState != null ? pendingSplitsState.hashCode() : 0);
    return result;
  }

  @Override
  public String toString() {
    return "HybridPendingSplitsState{"
        + "snapshotPendingSplitsState="
        + snapshotPendingSplitsState
        + ", pendingSplitsState="
        + pendingSplitsState
        + '}';
  }
}
