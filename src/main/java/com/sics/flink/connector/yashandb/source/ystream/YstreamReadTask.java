package com.sics.flink.connector.yashandb.source.ystream;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.record.ChangeEvent;
import com.sics.flink.connector.yashandb.source.record.DataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.record.MetadataChangeEvent;
import com.sics.flink.connector.yashandb.source.record.Operation;
import com.sics.flink.connector.yashandb.source.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.record.YstreamRecord;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import com.sics.ystream.YstreamClientBoot;
import com.sics.ystream.conf.StartMode;
import com.sics.ystream.conf.YstreamConfig;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.exception.YstreamSqlException;
import com.sics.ystream.metadata.Column;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.YstreamChunk;
import com.sics.ystream.result.YstreamColumn;
import com.sics.ystream.result.YstreamDml;
import com.sics.ystream.result.YstreamLcrInterface;
import com.sics.ystream.result.YstreamMetadata;
import com.sics.ystream.result.YstreamXactBegin;
import com.sics.ystream.result.YstreamXactCommit;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.sics.ystream.util.ChunkUtil;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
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
  private static final String YSTREAM_SERVER_STATUS =
      "SELECT STATUS FROM \"V_$YSTREAM_SERVER\" WHERE SERVER_NAME = '%s' ";
  private boolean interrupted = false;

  private Map<String, Transaction> transactionCache = new HashMap<>();
  private Position currentPosition;
  private Map<Integer,byte[]> newChunkCacheMap = new HashMap<>();
  private Map<Integer,Integer> chunkIdAndDataIdxMap = new HashMap<>();
  private Map<Integer,YstreamColumn> colIdAndYcolMap = new HashMap<>();
  private SourceRecord sourceRecordCache ;
  private String transactionIdCache;
  private TableMetadata tableMetadataCache;
  private Integer endColumnId;

  public YstreamReadTask(YashanDBSourceConfig sourceConfig) {
    this.sourceConfig = sourceConfig;
    this.tableList = sourceConfig.getTableList();
  }

  @Override
  public void init() throws FlinkException {
    // 创建数据源
    LOGGER.info("正在初始化 Ystream read task");
    try {
      this.connection =
          DriverManager.getConnection(
              sourceConfig.getUrl(), sourceConfig.getUsername(), sourceConfig.getPassword());
      this.statement = connection.createStatement();

    } catch (SQLException e) {
      interrupted = true;
      throw new FlinkException(e);
    }
  }

  @Override
  public void execute(JdbcSourceFetchTaskContext context) throws SQLException {
    this.context = context;
    YashanDBStreamSplit streamSplit = context.getStreamSplit();
    // 如果是首次启动
    if (streamSplit.isFirstStart()) {
      firstStart(context);
    } else {
      // 断点续传恢复
      recoverStart(context);
    }
  }

  private void recoverStart(JdbcSourceFetchTaskContext context) throws SQLException {
    // 查看serverName状态
    this.serverName = context.getStreamSplit().getServerName();
    context.setServerName(serverName);
    LOGGER.info("recover start for server: {}", serverName);
    LOGGER.info("stream split:{}", context.getStreamSplit());
    String status;
    try (ResultSet resultSet =
        statement.executeQuery(String.format(YSTREAM_SERVER_STATUS, serverName))) {
      if (resultSet.next()) {
        status = resultSet.getString(1);
      } else {
        throw new FlinkRuntimeException(
            "ystream serverName:{} not exist, please check ystream server status, no revert");
      }
    }
    LOGGER.info("ystream serverName:{} status:{}", serverName, status);
    String startServer = String.format(YSTREAM_START_SERVER_FORMAT, serverName);
    try {
      if (!status.equals("STARTED") && !status.equals("RUNNING")) {
        LOGGER.info("execute start server:{}", startServer);
        statement.execute(startServer);
      }
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "ystream serverName:" + serverName + " fail execute sql: " + startServer);
    }

    try (YstreamClientBoot<YstreamRecord> boot = YstreamClientBoot.getClient()) {
      boot.open(
          YstreamConfig.<YstreamRecord>builder()
              .setHost(sourceConfig.getHostname())
              .setPort(String.valueOf(sourceConfig.getPort()))
              .setUser(sourceConfig.getUsername())
              .setPassword(sourceConfig.getPassword())
              .setDeserializer(new YstreamDeserializer())
              .setRecoverPosition(context.getStreamSplit().getPosition())
              .setStartMode(StartMode.RECOVER)
              .setServerName(serverName)
              .build());
      while (!interrupted && context.isRunning()) {
        YstreamRecord next = boot.next();
        if (next != null) {
          processRecord(next);
        }
      }
    } catch (YstreamException | FlinkException e) {
      throw new RuntimeException("yastream client open error: " + e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void firstStart(JdbcSourceFetchTaskContext context) {
    this.serverName = RandomServerNameGenerator.generateRandomString();
    context.getStreamSplit().setServerName(serverName);
    LOGGER.info("ystream serverName: {}", serverName);
    LOGGER.info("stream split:{}", context.getStreamSplit());
    // 创建YStream Server
    LOGGER.info("初始化 Ystream 服务");
    try {
      String createServer =
          String.format(
              YSTREAM_CREATE_SERVER_FORMAT,
              serverName,
              sourceConfig.getUsername(),
              context.getStreamSplit().getStartScn1());
      LOGGER.info("start create ystream server : {}", createServer);
      statement.execute(createServer);
      context.setServerName(serverName);
      context.getStreamSplit().setFirstStart(false);
      // 指定表名
      String addTable =
          String.format(YSTREAM_ADD_TABLES_FORMAT, serverName, String.join(",", tableList), null);
      LOGGER.info("start execute :{}", addTable);
      statement.execute(addTable);
      // 启动YStream Server。
      String startServer = String.format(YSTREAM_START_SERVER_FORMAT, serverName);
      LOGGER.info("execute start server:{}", startServer);
      statement.execute(startServer);
      try (YstreamClientBoot<YstreamRecord> boot = YstreamClientBoot.getClient()) {

        boot.open(
            YstreamConfig.<YstreamRecord>builder()
                .setHost(sourceConfig.getHostname())
                .setPort(String.valueOf(sourceConfig.getPort()))
                .setUser(sourceConfig.getUsername())
                .setPassword(sourceConfig.getPassword())
                .setDeserializer(new YstreamDeserializer())
                .setRecoverPosition(context.getStreamSplit().getPosition())
                .setStartMode(StartMode.RECOVER)
                .setServerName(serverName)
                .build());
        while (!interrupted && context.isRunning()) {
          YstreamRecord next = boot.next();
          if (next != null) {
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
      interrupted = true;
      throw new FlinkRuntimeException(e);
    } catch (RuntimeException e) {
      e.printStackTrace();
      interrupted = true;
    }
  }

  private void processRecord(YstreamRecord ystreamRecord)
          throws FlinkException, InterruptedException, YstreamSqlException {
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
        if (ystreamLcr instanceof YstreamChunk) {
          handleYstreamChunk((YstreamChunk) ystreamLcr, ystreamRecord);
        } else {
          throw new FlinkException(
                  "not support lcrType: "
                          + lcrType
                          + ", but class is "
                          + ystreamLcr.getClass().getName());
        }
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

  /**
   * 此chunk只存在于after数据中
   * @param chunk
   * @param record
   */
  private void handleYstreamChunk(YstreamChunk chunk, YstreamRecord record) throws YstreamSqlException {
    Column column = chunk.getColumn();
    byte[] bytes = newChunkCacheMap.get(column.getColumnId());
    byte[] bytes1 = chunk.getBytes();
    byte[] bytes2 = appendBytes(bytes, bytes1);
    newChunkCacheMap.put(column.getColumnId(),bytes2);
    if (chunk.isEnd() && (column.getColumnId() == endColumnId)){
        ChangeEvent changeEvent = sourceRecordCache.getChangeEvent();
        DmlChangeEvent dmlChangeEvent = (DmlChangeEvent) changeEvent;
        Object[] newValues = dmlChangeEvent.getNewValues();
        for (Map.Entry<Integer, byte[]> entry : newChunkCacheMap.entrySet()) {
          Integer integer = entry.getKey();
          byte[] bytes3 = entry.getValue();
          YstreamColumn column1 = colIdAndYcolMap.get(integer);
          newValues[chunkIdAndDataIdxMap.get(integer)] = ChunkUtil.parseData(bytes3, column1.getColumn(),
                  tableMetadataCache.getCharset(),
                  tableMetadataCache.getNationalCharset());
        }
        dmlChangeEvent.setNewValues(newValues);
        transactionCache.get(transactionIdCache).getEvents().add(sourceRecordCache);
        // clear cache
        chunkIdAndDataIdxMap.clear();
        newChunkCacheMap.clear();
        colIdAndYcolMap.clear();
        sourceRecordCache = null;
        tableMetadataCache = null;

    }
  }

  private static byte[] appendBytes(byte[] bytes1,byte[] bytes2){
    try {
      ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
      byteArrayOutputStream.write(bytes1);
      byteArrayOutputStream.write(bytes2);
      return byteArrayOutputStream.toByteArray();
    } catch (IOException e) {
      LOGGER.error("append Chunk byte error:{}",e);
      throw new FlinkRuntimeException("append Chunk byte error",e);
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
    int size = (int) record.getTableMetadata().getColumns().stream().filter(column -> !column.isDeleted()).count();

    DmlChangeEvent dmlChangeEvent = null;
    Object[] newValues;
    Object[] oldValues;
    boolean isLob = false;
    switch (dml.getDmlType()) {
      case INSERT:
        newValues = new Object[size];
        for (int i = 0; i < newColumns.size(); i++) {
          YstreamColumn column = newColumns.get(i);
          if (column.isOutRow()){
            newChunkCacheMap.put(column.getColId(),column.getBytes());
            isLob = true;
            endColumnId = column.getColId();
            chunkIdAndDataIdxMap.put(column.getColId(),i);
            colIdAndYcolMap.put(column.getColId(),column);
          }
          Object data = column.getData();
          newValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_I, newValues, null);
        break;
      case UPDATE:
        Map<Integer,Integer> idxAndColIdMap = new HashMap<>();
        Map<Integer,Integer> colIdAndIdxMap = new HashMap<>();
        List<Column> columns = record.getTableMetadata().getColumns().stream().filter(column -> !column.isDeleted()).collect(Collectors.toList());
        for (int i = 0; i < columns.size(); i++) {
          idxAndColIdMap.put(i,columns.get(i).getColumnId());
          colIdAndIdxMap.put(columns.get(i).getColumnId(),i);
        }
        newValues = new Object[size];
        oldValues = new Object[size];
        Map<Integer, Object> colIdAndDataMap = new HashMap<>();
        for (YstreamColumn column : newColumns) {
          int colId = column.getColId();
          if (column.isOutRow()) {
            newChunkCacheMap.put(column.getColId(), column.getBytes());
            isLob = true;
            endColumnId = column.getColId();
            colIdAndYcolMap.put(column.getColId(), column);
            chunkIdAndDataIdxMap.put(colId, colIdAndIdxMap.get(colId));
          }
          newValues[colIdAndIdxMap.get(colId)] = column.getData();
          colIdAndDataMap.put(column.getColId(), column.getData());
        }

        for (YstreamColumn column : oldColumns) {
          Object data = column.getData();
          int colId = column.getColId();
          oldValues[colIdAndIdxMap.get(colId)] = data;
          Object newData = colIdAndDataMap.get(colId);
          if (newData == null) {
            newValues[colIdAndIdxMap.get(colId)] = data;
          } else {
            newValues[colIdAndIdxMap.get(colId)] = newData;
          }
        }

        dmlChangeEvent = new DmlChangeEvent(Operation.DML_U, newValues, oldValues);
        break;
      case DELETE:
        oldValues = new Object[size];
        for (int i = 0; i < oldColumns.size(); i++) {
          YstreamColumn column = oldColumns.get(i);
          Object data = column.getData();
          oldValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_D, null, oldValues);
        break;
      case CHUNK:
        // TODO:
    }
    if (isLob) {
      tableMetadataCache = record.getTableMetadata();
      sourceRecordCache = new SourceRecord(
              tableId,
              TableSchema.of(tableId, record.getTableMetadata()),
              dmlChangeEvent.getOp(),
              dml.getPosition(),
              dmlChangeEvent);
      transactionIdCache = transactionId;
    }else {
      SourceRecord sourceRecord =
              new SourceRecord(
                      tableId,
                      TableSchema.of(tableId, record.getTableMetadata()),
                      dmlChangeEvent.getOp(),
                      dml.getPosition(),
                      dmlChangeEvent);
      transaction.getEvents().add(sourceRecord);
    }
  }

//  private void queryLobData()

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
    currentPosition = ystreamLcr.getPosition();
  }

  @Override
  public void close() throws SQLException {
    interrupted = true;
    LOGGER.info("start drop server:{}", serverName);
    context.getStreamSplit().setPosition(currentPosition);
    try {
      statement.execute(String.format(YSTREAM_STOP_SERVER_FORMAT, serverName));
    } catch (SQLException e) {
      LOGGER.warn("stop serverName:{} error", serverName, e);
    }

    try {
      statement.close();
      connection.close();
    } catch (SQLException e) {
      LOGGER.warn("close connection error", e);
    }
  }
}
