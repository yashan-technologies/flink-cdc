package com.sics.flink.connector.yashandb.source.ystream;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.record.MetadataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.Operation;
import com.sics.flink.connector.yashandb.source.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.record.YstreamRecord;
import com.sics.ystream.YstreamClientBoot;
import com.sics.ystream.conf.YstreamConfig;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.exception.YstreamSqlException;
import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.YstreamColumn;
import com.sics.ystream.result.YstreamDml;
import com.sics.ystream.result.YstreamLcrInterface;
import com.sics.ystream.result.YstreamMetadata;
import com.sics.ystream.result.YstreamXactBegin;
import com.sics.ystream.result.YstreamXactCommit;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.util.FlinkException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Ystream 提取类 */
public class YstreamReadTask implements ReadTask {

  private static final Logger LOGGER = LoggerFactory.getLogger(YstreamReadTask.class);

  private final YashanDBSourceConfig sourceConfig;
  private Connection connection;
  private Statement statement;
  private List<String> tableList;
  private JdbcSourceFetchTaskContext context;
  private String serverName;

  private static final String YSTREAM_CREATE_SERVER_FORMAT =
      "EXEC DBMS_YSTREAM_ADM.CREATE('%s', '%s', %s)";
  private static final String YSTREAM_ADD_TABLES_FORMAT =
      "EXEC DBMS_YSTREAM_ADM.ADD_TABLES('%s', '%s', %s)";
  private static final String YSTREAM_START_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.START('%s')";
  private static final String YSTREAM_STOP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.STOP('%s')";
  private static final String YSTREAM_DROP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.DROP('%s')";
  private boolean interrupted = false;

  private Map<String, Transaction> transactionCache = new HashMap<>();

  public YstreamReadTask(YashanDBSourceConfig sourceConfig) {
    this.sourceConfig = sourceConfig;
    this.tableList = sourceConfig.getTableList();
  }

  @Override
  public void init() throws FlinkException {
    // 创建数据源
    LOGGER.info("正在初始化 Ystream read task");
    System.out.println("read task 初始化");
    try {
      this.connection =
          DriverManager.getConnection(
              sourceConfig.getUrl(), sourceConfig.getUsername(), sourceConfig.getPassword());
      this.statement = connection.createStatement();
      this.serverName = RandomServerNameGenerator.generateRandomString();
      System.out.println("ystream serverName: {" + serverName + "}");
      LOGGER.info("ystream serverName: {}", serverName);
    } catch (SQLException e) {
      interrupted = true;
      throw new FlinkException(e);
    }
  }

  @Override
  public void execute(JdbcSourceFetchTaskContext context) throws SQLException {
    this.context = context;
    // 创建YStream Server
    LOGGER.info("初始化 Ystream 服务");
    try {
      System.out.println(
          String.format(
              YSTREAM_CREATE_SERVER_FORMAT,
              serverName,
              sourceConfig.getUsername(),
              context.getStartScn()));
      statement.execute(
          String.format(
              YSTREAM_CREATE_SERVER_FORMAT,
              serverName,
              sourceConfig.getUsername(),
              context.getStartScn()));
      // 指定表名
      LOGGER.info(
          "execute: {}",
          String.format(YSTREAM_ADD_TABLES_FORMAT, serverName, String.join(",", tableList), null));
      System.out.println(
          String.format(YSTREAM_ADD_TABLES_FORMAT, serverName, String.join(",", tableList), null));
      statement.execute(
          String.format(YSTREAM_ADD_TABLES_FORMAT, serverName, String.join(",", tableList), null));
      // 启动YStream Server。
      statement.execute(String.format(YSTREAM_START_SERVER_FORMAT, serverName));

      try (YstreamClientBoot<YstreamRecord> boot = YstreamClientBoot.getClient()) {

        boot.open(
            YstreamConfig.<YstreamRecord>builder()
                .setHost(sourceConfig.getHostname())
                .setPort(String.valueOf(sourceConfig.getPort()))
                .setUser(sourceConfig.getUsername())
                .setPassword(sourceConfig.getPassword())
                .setDeserializer(new YstreamDeserializer())
                .setServerName(serverName)
                .build());
        System.out.println("stasrt");
        while (!interrupted && context.isRunning()) {
          YstreamRecord next = boot.next();
          if (next != null) {
            //                        System.out.println(next);
            processRecord(next);
          }
        }
      } catch (YstreamException | FlinkException e) {
        throw new RuntimeException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      System.out.println("finitsh");
    } catch (SQLException e) {
      e.printStackTrace();
      System.out.println(e);
      interrupted = true;
    } catch (RuntimeException e) {
      e.printStackTrace();
      interrupted = true;
    }
  }

  private void processRecord(YstreamRecord ystreamRecord)
      throws FlinkException, InterruptedException {
    YstreamLcrInterface ystreamLcr = ystreamRecord.getYstreamLcrInterface();
    LcrType lcrType = ystreamRecord.getYstreamLcrInterface().getLcrType();
    switch (lcrType) {
      case YSTREAM_METADATA:
        System.out.println("metadata");
        LOGGER.info("lcrType: {}, ystreamLcr: {}", lcrType, ystreamLcr);
        if (ystreamLcr instanceof YstreamMetadata) {
          handleYstreamMetadata((YstreamMetadata) ystreamLcr, ystreamRecord);
        } else {
          throw new FlinkException(
              "not support lcrType: "
                  + lcrType
                  + ", but class is "
                  + ystreamLcr.getClass().getName());
        }
        break;
      case YSTREAM_CHUNK:
        break;
      case YSTREAM_XACT:
        if (ystreamLcr instanceof YstreamXactBegin) {
          handleYstreamXactBegin((YstreamXactBegin) ystreamLcr);
        } else if (ystreamLcr instanceof YstreamXactCommit) {
          handleYstreamXactCommit((YstreamXactCommit) ystreamLcr);
        } else {
          throw new FlinkException(
              "not support lcrType: "
                  + lcrType
                  + ", but class is "
                  + ystreamLcr.getClass().getName());
        }
        break;
      case YSTREAM_DML:
        if (ystreamLcr instanceof YstreamDml) {
          try {
            handleYstreamDml((YstreamDml) ystreamLcr, ystreamRecord);
          } catch (YstreamSqlException e) {
            throw new FlinkException(e);
          }
        } else {
          throw new FlinkException(
              "not support lcrType: "
                  + lcrType
                  + ", but class is "
                  + ystreamLcr.getClass().getName());
        }
        break;
      case YSTREAM_DDL:
        throw new FlinkException("not support lcrType: " + lcrType);
    }
  }

  private void handleYstreamDml(YstreamDml dml, YstreamRecord record) throws YstreamSqlException {
    String transactionId = String.valueOf(dml.getTransactionId());
    Transaction transaction = transactionCache.get(transactionId);
    TableId tableId = new TableId(dml.getTableId().getSchema(), dml.getTableId().getTable());
    List<YstreamColumn> newColumns =
        dml.getNewValues().getColumns().stream()
            .sorted(Comparator.comparing(YstreamColumn::getColId))
            .collect(Collectors.toList());
    List<YstreamColumn> oldColumns =
        dml.getOldValues().getColumns().stream()
            .sorted(Comparator.comparing(YstreamColumn::getColId))
            .collect(Collectors.toList());
    int size = record.getTableMetadata().getColumns().size();
    DmlChangeEvent dmlChangeEvent = null;
    Object[] newValues;
    Object[] oldValues;
    switch (dml.getDmlType()) {
      case INSERT:
        newValues = new Object[size];
        for (int i = 0; i < newColumns.size(); i++) {
          Object data = newColumns.get(i).getData();
          newValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_I, newValues, null);
        break;
      case UPDATE:
        newValues = new Object[size];
        Map<Integer, Object> colDataMap = new HashMap<>();
        for (YstreamColumn column : newColumns) {
          colDataMap.put(column.getColId(), column.getData());
        }
        oldValues = new Object[size];
        for (int i = 0; i < oldColumns.size(); i++) {
          YstreamColumn column = oldColumns.get(i);
          Object data = column.getData();
          oldValues[i] = data;
          Object newData = colDataMap.get(column.getColId());
          if (newData == null) {
            newValues[i] = data;
          } else {
            newValues[i] = newData;
          }
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_U, newValues, oldValues);
        break;
      case DELETE:
        oldValues = new Object[size];
        for (int i = 0; i < oldColumns.size(); i++) {
          Object data = oldColumns.get(i).getData();
          oldValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_D, null, oldValues);
        break;
      case CHUNK:
        // TODO:
    }
    SourceRecord sourceRecord =
        new SourceRecord(
            tableId,
            TableSchema.of(tableId, record.getTableMetadata()),
            dmlChangeEvent.getOp(),
            dml.getPosition(),
            dmlChangeEvent);
    transaction.getEvents().add(sourceRecord);
  }

  private void handleYstreamXactBegin(YstreamXactBegin ystreamLcr) {
    String transactionId = String.valueOf(ystreamLcr.getTransactionId());
    Transaction transaction = new Transaction(transactionId, ystreamLcr.getCommitScn().getScn());
    transactionCache.put(transactionId, transaction);
  }

  private void handleYstreamMetadata(YstreamMetadata ystreamLcr, YstreamRecord record)
      throws InterruptedException {
    // 元数据信息，直接发送
    TableId tableId =
        new TableId(ystreamLcr.getTableId().getSchema(), ystreamLcr.getTableId().getTable());
    MetadataChangeEvent metadataChangeEvent =
        new MetadataChangeEvent(
            tableId,
            ystreamLcr.isUpdate(),
            ystreamLcr.getCharset(),
            ystreamLcr.getNationalCharset(),
            ystreamLcr.getColumnMetadatas());
    SourceRecord sourceRecord =
        new SourceRecord(
            tableId,
            TableSchema.of(tableId, record.getTableMetadata()),
            Operation.METADATA,
            // YstreamMetadata does not have a position
            null,
            metadataChangeEvent);
    this.context.getQueue().put(new DataChangeEvent(sourceRecord));
  }

  private void handleYstreamXactCommit(YstreamXactCommit ystreamLcr) throws InterruptedException {
    String transactionId = String.valueOf(ystreamLcr.getTransactionId());
    Transaction transaction = transactionCache.remove(transactionId);
    if (transaction == null) {
      LOGGER.trace("Transaction {} not found, commit skipped.", transactionId);
      return;
    }
    for (SourceRecord sourceRecord : transaction.getEvents()) {
      if (!context.isRunning()) {
        break;
      }
      SourceRecord record = sourceRecord;
      this.context.getQueue().put(new DataChangeEvent(record));
    }
  }

  @Override
  public void close() throws SQLException {
    interrupted = true;
    LOGGER.info("start drop server:{}", serverName);
    try {
      statement.execute(String.format(YSTREAM_STOP_SERVER_FORMAT, serverName));
      statement.execute(String.format(YSTREAM_DROP_SERVER_FORMAT, serverName));

    } catch (SQLException e) {
      LOGGER.warn("stop and drop serverName:{} error", serverName, e);
    }

    try {
      statement.close();
      connection.close();
    } catch (SQLException e) {
      LOGGER.warn("close connection error", e);
    }
  }
}
