package com.sics.flink.connector.yashandb.source.cdc.reader;

import com.sics.flink.connector.yashandb.source.cdc.reader.external.IncrementalSourceStreamFetcher;
import com.sics.ystream.result.Position;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A wrapper class that wraps {@link SourceReaderContext} for sharing message between {@link
 * com.sics.flink.connector.yashandb.source.YashanDBSourceReader} and {@link
 * IncrementalSourceSplitReader}.
 */
public class IncrementalSourceReaderContext {
  private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceStreamFetcher.class);
  private final SourceReaderContext sourceReaderContext;
  private volatile boolean isStreamSplitReaderSuspended;

  private volatile boolean hasAssignedStreamSplit;

  private volatile Position position;
  private volatile String serverName;
  private volatile Position appliedPosition;

  private volatile boolean isRunning = true;

  public IncrementalSourceReaderContext(SourceReaderContext sourceReaderContext) {
    this.sourceReaderContext = sourceReaderContext;
    this.isStreamSplitReaderSuspended = false;
    this.hasAssignedStreamSplit = false;
  }

  public boolean isRunning() {
    return isRunning;
  }

  public void setRunning(boolean running) {
    this.isRunning = running;
  }

  public Position getAppliedPosition() {
    return appliedPosition;
  }

  public void setAppliedPosition(Position appliedPosition) {
    this.appliedPosition = appliedPosition;
  }

  public Position getPosition() {
    return position;
  }

  public String getServerName() {
    return serverName;
  }

  public void setServerName(String serverName) {
    this.serverName = serverName;
  }

  public void setPosition(Position position) {
    this.position = position;
  }

  public SourceReaderContext getSourceReaderContext() {
    return sourceReaderContext;
  }

  public boolean isStreamSplitReaderSuspended() {
    return isStreamSplitReaderSuspended;
  }

  public void suspendStreamSplitReader() {
    this.isStreamSplitReaderSuspended = true;
  }

  public void wakeupSuspendedStreamSplitReader() {
    this.isStreamSplitReaderSuspended = false;
  }

  public boolean isHasAssignedStreamSplit() {
    return hasAssignedStreamSplit;
  }

  public void setHasAssignedStreamSplit(boolean hasAssignedStreamSplit) {
    this.hasAssignedStreamSplit = hasAssignedStreamSplit;
  }
}
