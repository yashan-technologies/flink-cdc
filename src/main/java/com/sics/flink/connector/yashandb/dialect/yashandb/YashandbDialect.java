package com.sics.flink.connector.yashandb.dialect.yashandb;

import com.sics.flink.connector.yashandb.converter.JdbcRowConverter;
import com.sics.flink.connector.yashandb.dialect.AbstractDialect;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.yashandb.jdbc.YasTypes;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.collections.CollectionUtils;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.FlinkRuntimeException;

/** JDBC dialect for Yashandb. */
public class YashandbDialect extends AbstractDialect {

  private static final long serialVersionUID = 1L;

  // Define MAX/MIN precision of TIMESTAMP type
  private static final int MAX_TIMESTAMP_PRECISION = 6;
  private static final int MIN_TIMESTAMP_PRECISION = 1;

  // Define MAX/MIN precision of DECIMAL type
  private static final int MAX_DECIMAL_PRECISION = 65;
  private static final int MIN_DECIMAL_PRECISION = 1;

  public String getCurrentScn() {
    return "SELECT CURRENT_SCN FROM SYS.\"V_$DATABASE\"";
  }

  public String getOldTransactionStartScn() {
    return "SELECT MIN(START_SCN) FROM SYS.V_$TRANSACTION WHERE STATUS = 'OPEN'";
  }

  @Override
  public Set<LogicalTypeRoot> supportedTypes() {
    return EnumSet.of(
        LogicalTypeRoot.CHAR,
        LogicalTypeRoot.VARCHAR,
        LogicalTypeRoot.BOOLEAN,
        LogicalTypeRoot.VARBINARY,
        LogicalTypeRoot.DECIMAL,
        LogicalTypeRoot.TINYINT,
        LogicalTypeRoot.SMALLINT,
        LogicalTypeRoot.INTEGER,
        LogicalTypeRoot.BIGINT,
        LogicalTypeRoot.FLOAT,
        LogicalTypeRoot.DOUBLE,
        LogicalTypeRoot.DATE,
        LogicalTypeRoot.TIME_WITHOUT_TIME_ZONE,
        LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
        LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
        LogicalTypeRoot.ARRAY);
  }

  @Override
  public String dialectName() {
    return "Yashandb";
  }

  @Override
  public JdbcRowConverter getRowConverter(RowType rowType) {
    return new YashandbRowConverter(rowType);
  }

  @Override
  public String getLimitClause(long limit) {
    return "LIMIT " + limit;
  }

  @Override
  public Optional<String> defaultDriverName() {
    return Optional.of("com.yashandb.jdbc.Driver");
  }

  @Override
  public String quoteIdentifier(String identifier) {
    return "\"" + identifier + "\"";
  }

  public String quoteStringClause(String string) {
    return "'" + string + "'";
  }

  @Override
  public Optional<String> getUpsertStatement(
      String schemaName, String tableName, String[] fieldNames, String[] uniqueKeyFields) {

    //        String sourceFields =
    //                Arrays.stream(fieldNames)
    //                        .map(f -> ":" + f + " " + quoteIdentifier(f))
    //                        .collect(Collectors.joining(", "));
    //
    //        String onClause =
    //                Arrays.stream(uniqueKeyFields)
    //                        .map(f -> "t." + quoteIdentifier(f) + "=s." + quoteIdentifier(f))
    //                        .collect(Collectors.joining(" and "));
    //
    //        final Set<String> uniqueKeyFieldsSet =
    //                Arrays.stream(uniqueKeyFields).collect(Collectors.toSet());
    //        String updateClause =
    //                Arrays.stream(fieldNames)
    //                        .filter(f -> !uniqueKeyFieldsSet.contains(f))
    //                        .map(f -> "t." + quoteIdentifier(f) + "=s." + quoteIdentifier(f))
    //                        .collect(Collectors.joining(", "));
    //
    //        String insertFields =
    //                Arrays.stream(fieldNames)
    //                        .map(this::quoteIdentifier)
    //                        .collect(Collectors.joining(", "));
    //
    //        String valuesClause =
    //                Arrays.stream(fieldNames)
    //                        .map(f -> "s." + quoteIdentifier(f))
    //                        .collect(Collectors.joining(", "));
    //
    //        // if we can't divide schema and table-name is risky to call
    // quoteIdentifier(tableName)
    //        // for example [tbo].[sometable] is ok but [tbo.sometable] is not
    //        String mergeQuery =
    //                " MERGE INTO "
    //                        + tableName
    //                        + " t "
    //                        + " USING (SELECT "
    //                        + sourceFields
    //                        + " FROM DUAL) s "
    //                        + " ON ("
    //                        + onClause
    //                        + ") "
    //                        + " WHEN MATCHED THEN UPDATE SET "
    //                        + updateClause
    //                        + " WHEN NOT MATCHED THEN INSERT ("
    //                        + insertFields
    //                        + ")"
    //                        + " VALUES ("
    //                        + valuesClause
    //                        + ")";
    //
    //        return Optional.of(mergeQuery);
    Set<String> uniqueKeySet = new HashSet<>(Arrays.asList(uniqueKeyFields));
    String insertPart = getInsertIntoStatement(schemaName, tableName, fieldNames);
    String updateSetClause =
        Arrays.stream(fieldNames)
            .filter(s -> !uniqueKeySet.contains(s))
            .map(name -> quoteIdentifier(name) + " = :" + name)
            .collect(Collectors.joining(", "));
    // 全主键使用纯insert
    if (updateSetClause.length() == 0) {
      return Optional.of(insertPart);
    }
    return Optional.of(insertPart + " ON DUPLICATE KEY UPDATE " + updateSetClause);
    //        String updateClause =
    //                Arrays.stream(fieldNames)
    //                        .map(f -> quoteIdentifier(f) + "=VALUES(" + quoteIdentifier(f) +
    // ")")
    //                        .collect(Collectors.joining(", "));
    //        return Optional.of(
    //                getInsertIntoStatement(tableName, fieldNames)
    //                        + " ON DUPLICATE KEY UPDATE "
    //                        + updateClause);
  }

  @Override
  public Optional<String> getBulkLoadStatement(
      String schemaName, String tableName, String[] fieldNames, String[] uniqueKeyFields) {
    String columns =
        Arrays.stream(fieldNames).map(this::quoteIdentifier).collect(Collectors.joining(", "));
    String placeholders =
        Arrays.stream(fieldNames).map(f -> ":" + f).collect(Collectors.joining(", "));
    return Optional.of(
        "INSERT /*+ BULKLOAD DEDUPLICATE */ INTO "
            + quoteIdentifier(schemaName)
            + "."
            + quoteIdentifier(tableName)
            + "("
            + columns
            + ")"
            + " VALUES ("
            + placeholders
            + ")");
  }

  @Override
  public boolean canHandle(String url) {
    return url.startsWith("jdbc:yasdb:");
  }

  @Override
  public Optional<Range> decimalPrecisionRange() {
    return Optional.of(Range.of(MIN_DECIMAL_PRECISION, MAX_DECIMAL_PRECISION));
  }

  @Override
  public Optional<Range> timestampPrecisionRange() {
    return Optional.of(Range.of(MIN_TIMESTAMP_PRECISION, MAX_TIMESTAMP_PRECISION));
  }

  public List<String> getYstreamPrepareSql(
      String serverName,
      String linkUser,
      @Nullable Long startScn,
      @Nullable List<String> schema,
      @Nullable List<String> tables,
      YstreamOptions options) {
    // Ystream limit the number of tables, to be resolved.
    return Arrays.asList(
        String.format(
            "EXEC DBMS_YSTREAM_ADM.CREATE('%s', '%s', %s)",
            serverName, linkUser, startScn == null ? "null" : startScn),
        String.format(
            "EXEC DBMS_YSTREAM_ADM.ADD_TABLES('%s', %s, %s)",
            serverName,
            CollectionUtils.isEmpty(tables) ? "null" : quoteStringClause(String.join(",", tables)),
            CollectionUtils.isEmpty(schema)
                ? null
                : quoteStringClause(
                    schema.stream().map(this::quoteIdentifier).collect(Collectors.joining(",")))),
        String.format(
            "EXEC DBMS_YSTREAM_ADM.SET_PARAMETER('%s', '%s', '%s')",
            serverName, "PARALLELISM", options.getYstreamParallel()),
        String.format(
            "EXEC DBMS_YSTREAM_ADM.SET_PARAMETER('%s', '%s', '%s')",
            serverName, "TXN_AGE_SPILL_THRESHOLD", options.getTxnAgeSpillThreshold()),
        String.format(
            "EXEC DBMS_YSTREAM_ADM.SET_PARAMETER('%s', '%s', '%s')",
            serverName, "TXN_LCR_SPILL_THRESHOLD", options.getTxnLcrSpillThreshold()),
        String.format(
            "EXEC DBMS_YSTREAM_ADM.SET_PARAMETER('%s', '%s', '%s')",
            serverName, "CHECKPOINT_INTERVAL", options.getCheckpointInterval()),
        String.format("EXEC DBMS_YSTREAM_ADM.START('%s')", serverName));
  }

  public String generateSplitQuerySql(YashanDBSnapshotSplit snapshotSplit) {
    String columnList =
        snapshotSplit.getTableSchema().getColumnList().stream()
            .map(tableColumn -> quoteIdentifier(tableColumn.getColName()))
            .collect(Collectors.joining(","));
    StringBuilder builder = new StringBuilder();
    builder
        .append("SELECT ")
        .append(columnList)
        .append(" FROM ")
        .append(quoteIdentifier(snapshotSplit.getTableId().getSchema()))
        .append(".")
        .append(quoteIdentifier(snapshotSplit.getTableId().getTable()));
    builder.append(" AS OF SCN ").append(snapshotSplit.getFlashbackScn());
    String whereClause = generateWhereClause(snapshotSplit);
    if (whereClause != null) {
      builder.append(" ").append(whereClause);
    }
    return builder.toString();
  }

  private String generateWhereClause(YashanDBSnapshotSplit snapshotSplit) {
    Object splitStart = snapshotSplit.getSplitStart();
    Object splitEnd = snapshotSplit.getSplitEnd();
    TableColumn splitColumn = snapshotSplit.getSplitColumn();
    if (splitStart == null && splitEnd == null) {
      return null;
    } else if (splitStart == null) {
      return " WHERE "
          + quoteIdentifier(splitColumn.getColName())
          + " <= "
          + splitData(splitColumn, splitEnd);
    } else if (splitEnd == null) {
      return "WHERE "
          + quoteIdentifier(splitColumn.getColName())
          + " > "
          + splitData(splitColumn, splitStart);
    } else {
      return "WHERE "
          + quoteIdentifier(splitColumn.getColName())
          + " > "
          + splitData(splitColumn, splitStart)
          + " AND "
          + quoteIdentifier(splitColumn.getColName())
          + " <= "
          + splitData(splitColumn, splitEnd);
    }
  }

  private String splitData(TableColumn splitColumn, Object data) {
    Integer colType = splitColumn.getColType();

    switch (colType) {
      case YasTypes.INTEGER:
        return data.toString();
      case YasTypes.DECIMAL:
      case YasTypes.BIGINT:
        // rowid
      case 0:
        return "'" + data.toString() + "'";
      default:
        throw new FlinkRuntimeException("not support split data type: " + colType);
    }
  }
}
