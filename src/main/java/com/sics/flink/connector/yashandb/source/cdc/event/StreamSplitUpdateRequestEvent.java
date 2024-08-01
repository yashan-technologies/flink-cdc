package com.sics.flink.connector.yashandb.source.cdc.event;

import org.apache.flink.api.connector.source.SourceEvent;

public class StreamSplitUpdateRequestEvent implements SourceEvent {

  private static final long serialVersionUID = 1L;

  public StreamSplitUpdateRequestEvent() {}
}
