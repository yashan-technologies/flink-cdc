package com.sics.flink.connector.yashandb.source.cdc.reader;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.reader.external.FetchTask;
import com.sics.flink.connector.yashandb.source.cdc.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.table.JdbcConnectorOptions;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import com.sics.ystream.result.Position;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Struct;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;

/** fetch task 上下文。 */
public class JdbcSourceFetchTaskContext implements FetchTask.Context {
  private Connection connection;
  private ArrayBlockingQueue<DataChangeEvent> queue;
  private YashanDBSourceConfig sourceConfig;
  private YashanDBStreamSplit streamSplit;
  private boolean isRunning = true;
  private String serverName;

  public JdbcSourceFetchTaskContext(YashanDBSourceConfig sourceConfig) throws SQLException {
    this.sourceConfig = sourceConfig;
    this.connection = YashanDBQueryUtils.createConnecion(sourceConfig);
  }

  @Override
  public boolean isRunning() {
    return isRunning;
  }

  public void configure(SourceSplitBase sourceSplit) {
    // initial stateful objects

    this.queue =
        new ArrayBlockingQueue<>(
            sourceConfig.getReadableConfig().get(JdbcConnectorOptions.MAX_QUEUE_SIZE));
    if (sourceSplit.isStreamSplit()) {
      this.streamSplit = sourceSplit.asStreamSplit();
    }
  }

  public YashanDBStreamSplit getStreamSplit() {
    return streamSplit;
  }

  public Connection getConnection() {
    return connection;
  }

  public ArrayBlockingQueue<DataChangeEvent> getQueue() {
    return queue;
  }

  @Override
  public TableId getTableId(SourceRecord record) {
    return record.getTableId();
  }

  @Override
  public Position getStreamOffset(SourceRecord record) {
    return record.getPosition();
  }

  @Override
  public String getServerName() {
    return serverName;
  }

  @Override
  public void setServerName(String serverName) {
    this.serverName = serverName;
  }

  @Override
  public boolean isDataChangeRecord(SourceRecord record) {
    return record.isDataChangeEvent();
  }

  @Override
  public boolean isRecordBetween(SourceRecord record, Object[] splitStart, Object[] splitEnd) {
    return true;
  }

  @Override
  public void rewriteOutputBuffer(
      Map<Struct, SourceRecord> outputBuffer, SourceRecord changeRecord) {}

  @Override
  public List<SourceRecord> formatMessageTimestamp(Collection<SourceRecord> snapshotRecords) {
    return new ArrayList<>(snapshotRecords);
  }

  @Override
  public void close() throws Exception {}

  public YashanDBSourceConfig getSourceConfig() {
    return sourceConfig;
  }
}
