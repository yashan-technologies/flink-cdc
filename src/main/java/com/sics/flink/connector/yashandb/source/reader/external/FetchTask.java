package com.sics.flink.connector.yashandb.source.reader.external;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.SourceRecord;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.ystream.result.Position;
import java.sql.SQLException;
import java.sql.Struct;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;

public interface FetchTask<Split> {

  /** Execute current task. */
  void execute(Context context) throws Exception;

  /** Returns current task is running or not. */
  boolean isRunning();

  /** Returns the split that the task used. */
  Split getSplit();

  /** Close current task. * */
  void close() throws SQLException;

  /** Base context used in the execution of fetch task. */
  interface Context {

    boolean isRunning();

    void configure(SourceSplitBase sourceSplit);

    ArrayBlockingQueue<DataChangeEvent> getQueue();

    TableId getTableId(SourceRecord record);

    Position getStreamOffset(SourceRecord record);

    boolean isDataChangeRecord(SourceRecord record);

    boolean isRecordBetween(SourceRecord record, Object[] splitStart, Object[] splitEnd);

    void rewriteOutputBuffer(Map<Struct, SourceRecord> outputBuffer, SourceRecord changeRecord);

    List<SourceRecord> formatMessageTimestamp(Collection<SourceRecord> snapshotRecords);

    void close() throws Exception;

    YashandbDialect getDataSourceDialect();

    YashanDBSourceConfig getSourceConfig();
  }
}
