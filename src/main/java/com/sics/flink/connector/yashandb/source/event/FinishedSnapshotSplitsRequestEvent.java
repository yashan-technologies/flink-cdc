package com.sics.flink.connector.yashandb.source.event;

import org.apache.flink.api.connector.source.SourceEvent;

public class FinishedSnapshotSplitsRequestEvent implements SourceEvent {

  private static final long serialVersionUID = 1L;

  public FinishedSnapshotSplitsRequestEvent() {}
}
