package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.sics.flink.connector.yashandb.source.cdc.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.source.cdc.ystream.YstreamReadTask;
import com.sics.ystream.result.Position;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBStreamFetchTask implements FetchTask<SourceSplitBase> {

  private static final Logger log = LoggerFactory.getLogger(YashanDBStreamFetchTask.class);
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
    // Ystream enter
    readTask = new YstreamReadTask(sourceFetchContext.getSourceConfig());
    readTask.init();
    readTask.execute(sourceFetchContext);
  }

  public void setWatermark(Position position) {
    this.readTask.setWatermark(position);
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
    log.info("Closing YashanDBStreamFetchTask for split: {}", split.splitId());
    readTask.close();
    taskRunning = false;
    log.info("YashanDBStreamFetchTask closed for split: {}", split.splitId());
  }
}
