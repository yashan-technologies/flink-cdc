package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.cdc.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.Operation;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.apache.flink.util.FlinkException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SnapshotReadTask implements ReadTask {
  private static final Logger LOGGER = LoggerFactory.getLogger(SnapshotReadTask.class);

  private final YashanDBSourceConfig sourceConfig;
  private Connection connection;
  private Statement statement;
  private JdbcSourceFetchTaskContext context;
  private boolean interrupted = false;
  private final YashanDBSnapshotSplit snapshotSplit;
  private final YashandbDialect dialect = new YashandbDialect();
  private ValueConverter[] converters;

  public SnapshotReadTask(YashanDBSourceConfig sourceConfig, YashanDBSnapshotSplit snapshotSplit) {
    this.sourceConfig = sourceConfig;
    this.snapshotSplit = snapshotSplit;
  }

  @Override
  public void init() throws FlinkException {
    // 创建数据源
    LOGGER.info("start init snapshot read task");
    try {
      this.connection =
          DriverManager.getConnection(
              sourceConfig.getUrl(), sourceConfig.getUsername(), sourceConfig.getPassword());
      this.statement = connection.createStatement();
      this.converters =
          ValueConverterGenerator.createConverters(snapshotSplit.getTableSchema().getColumnList());
    } catch (SQLException e) {
      interrupted = true;
      throw new FlinkException(e);
    }
  }

  @Override
  public void execute(JdbcSourceFetchTaskContext context)
      throws SQLException, InterruptedException {
    if (snapshotSplit.getFlashbackScn() == null) {
      throw new RuntimeException(
          "Flashback SCN is null for snapshot split "
              + snapshotSplit.getTableId()
              + ". This indicates the job is being restored from a checkpoint/savepoint where the previous run "
              + "stopped or failed during the snapshot phase. Since snapshot phase does not support resuming from "
              + "breakpoint, the flashback SCN was not captured. Please restart the job without the checkpoint/savepoint "
              + "to perform a fresh full snapshot read.");
    }
    String querySql = dialect.generateSplitQuerySql(snapshotSplit);
    LOGGER.info("execute snapshot query sql:{}", querySql);
    ResultSet resultSet = statement.executeQuery(querySql);
    int columnCount = resultSet.getMetaData().getColumnCount();
    this.context = context;
    while (resultSet.next()) {
      if (!context.isRunning()) {
        break;
      }
      Object[] row = new Object[columnCount];
      for (int i = 0; i < columnCount; i++) {
        row[i] = converters[i].convert(resultSet.getObject(i + 1));
      }
      SourceRecord sourceRecord = createSourceRecord(row, snapshotSplit.getTableSchema());
      this.context.getQueue().put(SourceRecords.fromSingleRecord(sourceRecord));
    }
  }

  private SourceRecord createSourceRecord(Object[] row, TableSchema tableSchema) {
    // dml
    DmlChangeEvent dmlChangeEvent = new DmlChangeEvent(Operation.DML_I, row, null);

    return new SourceRecord(
        tableSchema.getTableId(), tableSchema, Operation.DML_I, null, dmlChangeEvent);
  }

  @Override
  public void close() throws SQLException {
    interrupted = true;

    try {
      statement.close();
      connection.close();
    } catch (SQLException e) {
      LOGGER.warn("close connection error", e);
    }
  }
}
