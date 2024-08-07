package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.sics.flink.connector.yashandb.source.cdc.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.source.cdc.ystream.YstreamReadTask;
import com.sics.ystream.result.Position;
import java.sql.SQLException;

public class YashanDBStreamFetchTask implements FetchTask<SourceSplitBase> {

  private final YashanDBStreamSplit split;
  private volatile boolean taskRunning = false;
  private YstreamReadTask readTask;

  public YashanDBStreamFetchTask(YashanDBStreamSplit split) {
    this.split = split;
  }

  @Override
  public void execute(Context context) throws Exception {
    JdbcSourceFetchTaskContext sourceFetchContext = (JdbcSourceFetchTaskContext) context;
    taskRunning = true;
    // Ystream入口
    readTask = new YstreamReadTask(sourceFetchContext.getSourceConfig());
    readTask.init();
    readTask.execute(sourceFetchContext);
  }

  public void setYstreamClientBootAppliedPosition(Position position) {
    this.readTask.setYstreamClientBootAppliedPosition(position);
  }

  @Override
  public boolean isRunning() {
    return taskRunning;
  }

  @Override
  public YashanDBStreamSplit getSplit() {
    return split;
  }

  @Override
  public void close() throws SQLException {
    readTask.close();
    taskRunning = false;
  }
}
