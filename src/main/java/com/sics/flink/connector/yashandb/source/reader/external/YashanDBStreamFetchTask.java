package com.sics.flink.connector.yashandb.source.reader.external;

import com.sics.flink.connector.yashandb.source.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.ystream.YstreamReadTask;
import com.sics.flink.connector.yashandb.split.YashanDBSourceSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import java.sql.SQLException;

public class YashanDBStreamFetchTask implements FetchTask<YashanDBSourceSplit> {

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
