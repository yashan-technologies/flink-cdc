package com.sics.flink.connector.yashandb.source.cdc.reader.external;

import com.sics.flink.connector.yashandb.source.cdc.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.ystream.SnapshotReadTask;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBScanFetchTask implements FetchTask<SourceSplitBase> {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBScanFetchTask.class);
  protected volatile boolean taskRunning = false;

  protected final YashanDBSnapshotSplit snapshotSplit;

  public YashanDBScanFetchTask(YashanDBSnapshotSplit snapshotSplit) {
    this.snapshotSplit = snapshotSplit;
  }

  @Override
  public void execute(Context context) throws Exception {

    // 生成低水位线：（最低的scn）,并发送处理

    // 执行全量查询任务
    taskRunning = true;
    SnapshotReadTask readTask = new SnapshotReadTask(context.getSourceConfig(), snapshotSplit);
    readTask.init();
    readTask.execute((JdbcSourceFetchTaskContext) context);
    snapshotSplit.setReadFinished(true);
    taskRunning = false;
    readTask.close();
    // 生成高水位线：（最高的scn）, 并发送处理
    // TODO: 以最高的水位线来做checkpoints处理？
    // TODO: 流读取优化？？？
    // 当低水印等于高水印时跳过流读取的优化

  }

  @Override
  public boolean isRunning() {
    return taskRunning;
  }

  @Override
  public YashanDBSnapshotSplit getSplit() {
    return snapshotSplit;
  }

  @Override
  public void close() throws SQLException {
    taskRunning = false;
  }
}
