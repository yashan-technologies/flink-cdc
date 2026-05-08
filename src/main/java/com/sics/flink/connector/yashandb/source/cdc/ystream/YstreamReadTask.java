package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.reader.JdbcSourceFetchTaskContext;
import com.sics.flink.connector.yashandb.source.cdc.record.ChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.DdlChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.MetadataChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.Operation;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.record.YstreamRecord;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import com.sics.flink.connector.yashandb.utils.DataUtils;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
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
import com.sics.ystream.result.YstreamDdl;
import com.sics.ystream.result.YstreamDml;
import com.sics.ystream.result.YstreamLcrInterface;
import com.sics.ystream.result.YstreamMetadata;
import com.sics.ystream.result.YstreamXactBegin;
import com.sics.ystream.result.YstreamXactCommit;
import com.sics.ystream.result.YstreamXactRollbackToSavepoint;
import com.sics.ystream.result.YstreamXactSavepoint;
import com.sics.ystream.util.ChunkUtil;
import com.yashandb.jdbc.YasTypes;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Ystream read task. */
public class YstreamReadTask implements ReadTask {

  private static final Logger LOGGER = LoggerFactory.getLogger(YstreamReadTask.class);

  private final YashanDBSourceConfig sourceConfig;
  private Connection connection;
  private Statement statement;
  private List<String> tableList;
  private JdbcSourceFetchTaskContext context;
  private String serverName;
  private boolean interrupted = false;
  private static final Set<Integer> outRowDataType = new HashSet<>();

  static {
    outRowDataType.add(YasTypes.BLOB);
    outRowDataType.add(YasTypes.CLOB);
    outRowDataType.add(YasTypes.NCLOB);
  }

  private final Map<String, Transaction> transactionCache = new HashMap<>();
  private Position currentPosition;
  private final Map<Integer, byte[]> newChunkCacheMap = new HashMap<>();
  private final Map<Integer, Integer> chunkIdAndDataIdxMap = new HashMap<>();
  private final Map<Integer, YstreamColumn> colIdAndYcolMap = new HashMap<>();
  private SourceRecord sourceRecordCache;
  private String transactionIdCache;
  private TableMetadata tableMetadataCache;
  private Integer endColumnId;

  private Position startPosition;

  private Map<TableId, List<String>> tableIdAndPrimaryKeyMap = new HashMap<>();
  private ValueConverter[] converters;
  private YstreamClientBoot<YstreamRecord> ystreamClientBoot;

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

  public void setWatermark(Position position) {
    if (ystreamClientBoot != null
        && position.compareTo(context.getStreamSplit().getPosition()) > 0) {
      this.ystreamClientBoot.setAppliedPosition(position);
    }
  }

  @Override
  public void execute(JdbcSourceFetchTaskContext context) throws SQLException {
    // ystream暂不支持主键元数据信息
    // 查询主键信息
    try {
      tableIdAndPrimaryKeyMap = queryPrimaryKey(context.getSourceConfig().getTableList());

      this.context = context;
      YashanDBStreamSplit streamSplit = context.getStreamSplit();
      // 如果是首次启动
      if (streamSplit.isFirstStart()) {
        this.serverName = sourceConfig.getYstreamServerName();
        LOGGER.info("ystream serverName: {}", sourceConfig.getYstreamServerName());
        LOGGER.info("stream split:{}", context.getStreamSplit());

        // 根据配置决定是否自动创建ystream server
        if (!sourceConfig.isYstreamManualServer()) {
          // 创建YStream Server
          LOGGER.info("init Ystream serverName");
          YashandbDialect dialect = new YashandbDialect();
          List<String> prepareSql =
              dialect.getYstreamPrepareSql(
                  sourceConfig.getYstreamServerName(),
                  sourceConfig.getUsername(),
                  context.getStreamSplit().getStartScn1(),
                  sourceConfig.getSchemaList(),
                  sourceConfig.getTableList(),
                  sourceConfig.getYstreamOptions());

          for (String sql : prepareSql) {
            try {
              statement.execute(sql);
            } catch (SQLException e) {
              LOGGER.error("init Ystream server fail, execute SQL:{}", sql, e);
              interrupted = true;
              throw new FlinkRuntimeException("init Ystream server fail, execute SQL:" + sql, e);
            }
          }
        } else {
          LOGGER.info("Using manually configured ystream server, skip auto creation");
        }
      } else {
        // 断点续传恢复
        // 查看serverName状态
        this.serverName = sourceConfig.getYstreamServerName();
        context.setServerName(serverName);
        LOGGER.info("recover start for server: {}", serverName);
        LOGGER.info("stream split:{}", context.getStreamSplit());
      }
      startPosition = context.getStreamSplit().getPosition();
      startYstream(context, startPosition);
    } catch (Exception e) {
      throw e;
    }
  }

  private Map<TableId, List<String>> queryPrimaryKey(List<String> tableList) {
    Map<TableId, List<String>> tableIdListMap = new HashMap<>();
    for (String table : tableList) {
      String[] split = table.split("\\.");
      TableId tableId = new TableId(split[0], split[1]);
      List<String> primaryList = YashanDBQueryUtils.queryTablePrimary(connection, tableId);
      tableIdListMap.put(tableId, primaryList);
    }
    return tableIdListMap;
  }

  private static final int DEFAULT_RETRY_INTERVAL_MS = 1000;
  private static final double RETRY_BACKOFF_MULTIPLIER = 2.0;

  private void startYstream(JdbcSourceFetchTaskContext context, Position position) {
    LOGGER.info(
        "start open ystream for ystream server:{}, start position: {}", serverName, position);

    int maxRetries = sourceConfig.getYstreamConnectMaxRetries();
    int retryCount = 0;

    while (!interrupted && context.isRunning()) {
      try (YstreamClientBoot<YstreamRecord> boot = YstreamClientBoot.getClient()) {
        boot.open(
            YstreamConfig.<YstreamRecord>builder()
                .setHost(sourceConfig.getHostname())
                .setPort(String.valueOf(sourceConfig.getPort()))
                .setUser(sourceConfig.getUsername())
                .setPassword(sourceConfig.getPassword())
                .setDeserializer(new YstreamDeserializer())
                .setRecoverPosition(position)
                .setStartMode(StartMode.RECOVER)
                .setPollTimeout(sourceConfig.getYstreamOptions().getPollTimeout())
                .setClientResponseTimeout(
                    sourceConfig.getYstreamOptions().getClientResponseTimeout())
                .setQueueSize(sourceConfig.getYstreamOptions().getQueueSize())
                .setServerName(serverName)
                .build());
        this.ystreamClientBoot = boot;
        while (!interrupted && context.isRunning()) {
          YstreamRecord next = boot.next();
          if (next != null) {
            processRecord(next);
            startPosition = getStartPositionFromRecord(next);
          }
        }
        return;
      } catch (YstreamException e) {
        if (maxRetries == Integer.MAX_VALUE || retryCount < maxRetries) {
          retryCount++;
          long retryIntervalMs = calculateRetryInterval(retryCount);
          String maxRetriesDisplay =
              maxRetries == Integer.MAX_VALUE ? "infinite" : String.valueOf(maxRetries);
          LOGGER.warn(
              "ystream client open error (attempt {}/{}), will retry after {} ms. Error: {}",
              retryCount,
              maxRetriesDisplay,
              retryIntervalMs,
              e.getMessage(),
              e);
          try {
            Thread.sleep(retryIntervalMs);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("ystream retry interrupted", ie);
          }
        } else {
          LOGGER.error(
              "ystream client open error after {} retries, giving up. Error: {}",
              maxRetries,
              e.getMessage(),
              e);
          throw new RuntimeException(
              "ystream client open error after " + maxRetries + " retries: " + e, e);
        }
      } catch (FlinkException e) {
        throw new RuntimeException("ystream client open error", e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception e) {
        throw new RuntimeException("ystream client unexpected error: " + e, e);
      }
    }
  }

  private Position getStartPositionFromRecord(YstreamRecord next) {
    switch (next.getYstreamLcrInterface().getLcrType()) {
      case YSTREAM_DML:
      case YSTREAM_DDL:
        return next.getYstreamLcrInterface().getPosition();
      case YSTREAM_XACT:
        if (next.getYstreamLcrInterface() instanceof YstreamXactRollbackToSavepoint) {
          return next.getYstreamLcrInterface().getPosition();
        } else if (next.getYstreamLcrInterface() instanceof YstreamXactCommit) {
          return next.getYstreamLcrInterface().getPosition();
        } else if (next.getYstreamLcrInterface() instanceof YstreamXactSavepoint) {
          return next.getYstreamLcrInterface().getPosition();
        } else {
          return startPosition;
        }
      default:
        return startPosition;
    }
  }

  private long calculateRetryInterval(int retryCount) {
    long interval =
        DEFAULT_RETRY_INTERVAL_MS * (long) Math.pow(RETRY_BACKOFF_MULTIPLIER, retryCount - 1);
    return Math.min(interval, 30000);
  }

  private void processRecord(YstreamRecord ystreamRecord)
      throws FlinkException, InterruptedException, YstreamSqlException {
    YstreamLcrInterface ystreamLcr = ystreamRecord.getYstreamLcrInterface();
    LcrType lcrType = ystreamRecord.getYstreamLcrInterface().getLcrType();
    switch (lcrType) {
      case YSTREAM_METADATA:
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
        if (ystreamLcr instanceof YstreamDdl) {
          handleYstreamDdl((YstreamDdl) ystreamLcr, ystreamRecord);
        } else {
          throw new FlinkException(
              "not support lcrType: "
                  + lcrType
                  + ", but class is "
                  + ystreamLcr.getClass().getName());
        }
        break;
      default:
        throw new FlinkException("not support lcrType: " + lcrType);
    }
  }

  private void handleYstreamDdl(YstreamDdl ddl, YstreamRecord record) throws InterruptedException {
    DdlChangeEvent ddlChangeEvent =
        new DdlChangeEvent(
            ddl.getTableId(),
            ddl.getOldTableId(),
            ddl.isRecover(),
            ddl.getTransactionId(),
            ddl.getDdlType(),
            ddl.getObjectType(),
            ddl.getSsn(),
            ddl.getCurrentScn().getScn(),
            ddl.getDdlText(),
            ddl.getYstreamMetadata());
    TableId tableId = new TableId(ddl.getTableId().getSchema(), ddl.getTableId().getTable());
    SourceRecord sourceRecord =
        new SourceRecord(
            tableId,
            TableSchema.of(tableId, record.getTableMetadata()),
            ddlChangeEvent.getOp(),
            ddl.getPosition(),
            ddlChangeEvent);
    this.context.getQueue().put(new SourceRecords(Collections.singletonList(sourceRecord)));
    currentPosition = ddl.getPosition();
  }

  private void handleYstreamChunk(YstreamChunk chunk, YstreamRecord record)
      throws YstreamSqlException {
    Column column = chunk.getColumn();
    byte[] bytes = newChunkCacheMap.get(column.getColumnId());
    byte[] bytes1 = chunk.getBytes();
    byte[] bytes2 = appendBytes(bytes, bytes1);
    newChunkCacheMap.put(column.getColumnId(), bytes2);
    if (chunk.isEnd() && (column.getColumnId() == endColumnId)) {
      ChangeEvent changeEvent = sourceRecordCache.getChangeEvent();
      DmlChangeEvent dmlChangeEvent = (DmlChangeEvent) changeEvent;
      Object[] newValues = dmlChangeEvent.getNewValues();
      for (Map.Entry<Integer, byte[]> entry : newChunkCacheMap.entrySet()) {
        Integer integer = entry.getKey();
        byte[] bytes3 = entry.getValue();
        YstreamColumn column1 = colIdAndYcolMap.get(integer);
        newValues[chunkIdAndDataIdxMap.get(integer)] =
            ChunkUtil.parseData(
                bytes3,
                column1.getColumn(),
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

  private static byte[] appendBytes(byte[] bytes1, byte[] bytes2) {
    try {
      ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
      byteArrayOutputStream.write(bytes1);
      byteArrayOutputStream.write(bytes2);
      return byteArrayOutputStream.toByteArray();
    } catch (IOException e) {
      LOGGER.error("append Chunk byte error", e);
      throw new FlinkRuntimeException("append Chunk byte error", e);
    }
  }

  private Object convertData(YstreamColumn column) throws YstreamSqlException {
    switch (column.getColumn().getDataType()) {
      case YasTypes.DS_INTERVAL:
        return DataUtils.intervalDayToLong((String) column.getData());
      case YasTypes.YM_INTERVAL:
        return DataUtils.intervalYearToLong((String) column.getData());
      default:
        return column.getData();
    }
  }

  private void handleYstreamDml(YstreamDml dml, YstreamRecord record) throws YstreamSqlException {
    String transactionId = String.valueOf(dml.getTransactionId());
    Transaction transaction = transactionCache.get(transactionId);
    TableId tableId = new TableId(dml.getTableId().getSchema(), dml.getTableId().getTable());
    List<YstreamColumn> newColumns = getNewColumnsExcludeDeletedColumn(dml);
    List<YstreamColumn> oldColumns = getOldColumnsExcludeDeletedColumn(dml);
    List<Column> metadataColumns =
        record.getTableMetadata().getColumns().stream()
            .filter(column -> !column.isDeleted())
            .collect(Collectors.toList());
    int size = metadataColumns.size();

    DmlChangeEvent dmlChangeEvent = null;
    Object[] newValues;
    Object[] oldValues;
    boolean isLob = false;
    switch (dml.getDmlType()) {
      case INSERT:
        newValues = new Object[size];
        for (int i = 0; i < newColumns.size(); i++) {
          YstreamColumn column = newColumns.get(i);
          if (column.isOutRow()) {
            newChunkCacheMap.put(column.getColId(), column.getBytes());
            isLob = true;
            endColumnId = column.getColId();
            chunkIdAndDataIdxMap.put(column.getColId(), i);
            colIdAndYcolMap.put(column.getColId(), column);
          }
          Object data = convertData(column);
          newValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_I, newValues, null);
        break;
      case UPDATE:
        // cache column id and index map
        Map<Integer, Integer> colIdAndIdxMap = new HashMap<>();
        // cache lob column and column id map
        Map<String, Integer> lobAndColIdMap = new HashMap<>();
        // cache column name and column id map
        Map<String, Integer> colNameAndColIdMap = new HashMap<>();
        for (int i = 0; i < metadataColumns.size(); i++) {
          Column column = metadataColumns.get(i);
          colIdAndIdxMap.put(column.getColumnId(), i);
          if (outRowDataType.contains(column.getDataType())) {
            lobAndColIdMap.put(column.getColumnName(), column.getColumnId());
          }
          colNameAndColIdMap.put(column.getColumnName(), column.getColumnId());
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
          lobAndColIdMap.remove(column.getColumn().getColumnName());
          newValues[colIdAndIdxMap.get(colId)] = convertData(column);
          colIdAndDataMap.put(column.getColId(), convertData(column));
        }

        for (YstreamColumn column : oldColumns) {
          Object data = convertData(column);
          int colId = column.getColId();
          lobAndColIdMap.remove(column.getColumn().getColumnName());
          oldValues[colIdAndIdxMap.get(colId)] = data;
          Object newData = colIdAndDataMap.get(colId);
          if (newData == null) {
            newValues[colIdAndIdxMap.get(colId)] = data;
          } else {
            newValues[colIdAndIdxMap.get(colId)] = newData;
          }
        }
        queryLobData(newValues, tableId, colNameAndColIdMap, lobAndColIdMap, colIdAndIdxMap);
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_U, newValues, oldValues);
        break;
      case DELETE:
        oldValues = new Object[size];
        for (int i = 0; i < oldColumns.size(); i++) {
          YstreamColumn column = oldColumns.get(i);
          Object data = convertData(column);
          oldValues[i] = data;
        }
        dmlChangeEvent = new DmlChangeEvent(Operation.DML_D, null, oldValues);
        break;
      case CHUNK:
        // Chunk data won't end up here.
    }
    if (isLob) {
      tableMetadataCache = record.getTableMetadata();
      sourceRecordCache =
          new SourceRecord(
              tableId,
              TableSchema.of(tableId, record.getTableMetadata()),
              dmlChangeEvent.getOp(),
              dml.getPosition(),
              dmlChangeEvent);
      transactionIdCache = transactionId;
    } else {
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

  private static List<YstreamColumn> getOldColumnsExcludeDeletedColumn(YstreamDml dml) {
    return dml.getOldValues().getColumns().stream()
        .filter(ystreamColumn -> !ystreamColumn.getColumn().isDeleted())
        .sorted(Comparator.comparing(YstreamColumn::getColId))
        .collect(Collectors.toList());
  }

  private static List<YstreamColumn> getNewColumnsExcludeDeletedColumn(YstreamDml dml) {
    return dml.getNewValues().getColumns().stream()
        .filter(ystreamColumn -> !ystreamColumn.getColumn().isDeleted())
        .sorted(Comparator.comparing(YstreamColumn::getColId))
        .collect(Collectors.toList());
  }

  /** There is still a lot of room for optimization here。 */
  private void queryLobData(
      Object[] objects,
      TableId tableId,
      Map<String, Integer> colNameAndColIdMap,
      Map<String, Integer> lobAndColIdMap,
      Map<Integer, Integer> colIdAndIdxMap) {
    if (lobAndColIdMap.isEmpty()) {
      return;
    }
    StringBuilder builder = new StringBuilder();
    List<String> primaryList = tableIdAndPrimaryKeyMap.get(tableId);
    if (primaryList == null || primaryList.isEmpty()) {
      LOGGER.warn(
          "no primary key table：{} ,unable to query lob column data：{}", tableId, lobAndColIdMap);
      return;
    }
    Map<String, Object> stringObjectMap = new HashMap<>();
    primaryList.forEach(
        s -> stringObjectMap.put(s, objects[colIdAndIdxMap.get(colNameAndColIdMap.get(s))]));
    builder
        .append("select ")
        .append(
            lobAndColIdMap.keySet().stream()
                .map(s -> "\"" + s + "\"")
                .collect(Collectors.joining(",")))
        .append(" FROM ")
        .append("\"")
        .append(tableId.getSchema())
        .append("\".\"")
        .append(tableId.getTable())
        .append("\"")
        // TODO: data type
        .append(" WHERE ")
        .append(
            stringObjectMap.entrySet().stream()
                .map(
                    stringObjectEntry ->
                        "\""
                            + stringObjectEntry.getKey()
                            + "\" = '"
                            + stringObjectEntry.getValue()
                            + "'")
                .collect(Collectors.joining(" AND ")));
    try (ResultSet resultSet = statement.executeQuery(builder.toString())) {
      if (resultSet.next()) {
        for (Map.Entry<String, Integer> entry : lobAndColIdMap.entrySet()) {
          Object object = resultSet.getObject(entry.getKey());
          if (object instanceof Clob) {
            objects[colIdAndIdxMap.get(entry.getValue())] =
                ((Clob) object).getSubString(1L, (int) ((Clob) object).length());
          } else if (object instanceof Blob) {
            objects[colIdAndIdxMap.get(entry.getValue())] =
                ((Blob) object).getBytes(1L, (int) ((Blob) object).length());
          } else {
            objects[colIdAndIdxMap.get(entry.getValue())] = object;
          }
        }
      } else {
        LOGGER.warn(
            "primary key table：{} , unable to query lob column data：{}", tableId, lobAndColIdMap);
      }
    } catch (SQLException e) {
      throw new FlinkRuntimeException("query table:" + tableId + " lob data error", e);
    }
  }

  private void handleYstreamXactBegin(YstreamXactBegin ystreamLcr) {
    String transactionId = String.valueOf(ystreamLcr.getTransactionId());
    Transaction transaction = new Transaction(transactionId, ystreamLcr.getCommitScn().getScn());
    transactionCache.put(transactionId, transaction);
  }

  private void handleYstreamMetadata(YstreamMetadata ystreamLcr, YstreamRecord record)
      throws InterruptedException {
    // Metadata information, sent directly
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
            currentPosition,
            metadataChangeEvent);
    this.context.getQueue().put(SourceRecords.fromSingleRecord(sourceRecord));
  }

  private void handleYstreamXactCommit(YstreamXactCommit ystreamLcr) throws InterruptedException {
    String transactionId = String.valueOf(ystreamLcr.getTransactionId());
    Transaction transaction = transactionCache.remove(transactionId);
    if (transaction == null) {
      LOGGER.trace("Transaction {} not found, commit skipped.", transactionId);
      return;
    }

    this.context.getQueue().put(new SourceRecords(transaction.getEvents()));
    currentPosition = ystreamLcr.getPosition();
  }

  @Override
  public void close() throws SQLException {
    LOGGER.info("Closing YstreamReadTask for server: {}", serverName);
    interrupted = true;
    context.getStreamSplit().setPosition(currentPosition);

    try {
      ystreamClientBoot.close();
      statement.close();
      connection.close();
    } catch (SQLException e) {
      LOGGER.warn("close connection error", e);
    }
    LOGGER.info("YstreamReadTask closed for server: {}", serverName);
  }
}
