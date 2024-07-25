package com.sics.flink.connector.yashandb.source.reader;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.reader.external.FetchTask;
import com.sics.flink.connector.yashandb.source.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.SourceRecord;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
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

public class JdbcSourceFetchTaskContext implements FetchTask.Context {
  private Connection connection;
  private ArrayBlockingQueue<DataChangeEvent> queue;
  private YashanDBSourceConfig sourceConfig;
  private String startScn;
  private boolean isRunning = true;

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
      this.startScn = sourceSplit.asStreamSplit().getStartScn();
    }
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

  @Override
  public YashandbDialect getDataSourceDialect() {
    return null;
  }

  public YashanDBSourceConfig getSourceConfig() {
    return sourceConfig;
  }

  public String getStartScn() {
    return startScn;
  }
}
