package com.sics.flink.connector.yashandb.utils;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;

public class YashanDBQueryUtils {

  private static final YashandbDialect dialect = new YashandbDialect();

  public static long displayCurrentScn(YashanDBSourceConfig sourceConfig) throws FlinkException {
    try (Connection connection = createConnecion(sourceConfig)) {
      return currentRedoLogScn(connection);
    } catch (Exception e) {
      throw new FlinkException("Read the redoLog offset error", e);
    }
  }

  public static long currentRedoLogScn(Connection connection) {
    try (Statement statement = connection.createStatement()) {
      ResultSet resultSet = statement.executeQuery(dialect.getCurrentScn());
      if (resultSet.next()) {
        return resultSet.getLong(1);
      } else {
        throw new FlinkRuntimeException(
            "Cannot read the scn via '"
                + dialect.getCurrentScn()
                + "'. Make sure your server is correctly configured");
      }
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot read the redo log position via '"
              + dialect.getCurrentScn()
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static Long queryOldTransactionStartScn(Connection connection) {
    try (Statement statement = connection.createStatement()) {
      ResultSet resultSet = statement.executeQuery(dialect.getOldTransactionStartScn());
      if (resultSet.next()) {
        long aLong = resultSet.getLong(1);
        if (resultSet.wasNull()) {
          return null;
        } else {
          return aLong;
        }
      } else {
        return null;
      }
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot read the redo log position via '"
              + dialect.getOldTransactionStartScn()
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static Connection createConnecion(YashanDBSourceConfig sourceConfig) throws SQLException {
    return DriverManager.getConnection(
        sourceConfig.getUrl(), sourceConfig.getUsername(), sourceConfig.getPassword());
  }

  public static TableSchema queryTableSchema(Connection connection, TableId tableId) {
    try (ResultSet resultSet =
        connection.getMetaData().getColumns("", tableId.getSchema(), tableId.getTable(), null)) {
      List<TableColumn> columnList = new ArrayList<>();
      while (resultSet.next()) {
        String columnName = resultSet.getString("COLUMN_NAME");
        int dataType = resultSet.getInt("DATA_TYPE");
        columnList.add(new TableColumn(columnName, dataType));
      }
      return new TableSchema(tableId, columnList);
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot read the redo log position via '"
              + dialect.getCurrentScn()
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static List<String> queryTablePrimary(Connection connection, TableId tableId) {
    try (ResultSet resultSet =
        connection.getMetaData().getPrimaryKeys("", tableId.getSchema(), tableId.getTable())) {
      List<String> columnList = new ArrayList<>();
      while (resultSet.next()) {
        String columnName = resultSet.getString(4);
        columnList.add(columnName);
      }
      return columnList;
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot read the redo log position via '"
              + dialect.getCurrentScn()
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static String quote(String dbOrTableName) {
    if (dbOrTableName.startsWith("\"")) {
      return dbOrTableName;
    }
    return "\"" + dbOrTableName + "\"";
  }

  public static List<TableId> queryTableFromSchema(Connection jdbc, List<String> schemaList) {
    final String minMaxQuery =
        String.format(
            "SELECT OWNER,TABLE_NAME FROM ALL_TABLES where OWNER in (%s)",
            schemaList.stream().map(s -> "'" + s + "'").collect(Collectors.joining(",")));
    List<TableId> tableIds = new ArrayList<>();
    try (Statement statement = jdbc.createStatement()) {
      ResultSet resultSet = statement.executeQuery(minMaxQuery);
      while (resultSet.next()) {
        String schema = resultSet.getString(1);
        String table = resultSet.getString(2);
        tableIds.add(new TableId(schema, table));
      }
      return tableIds;
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot query table from schema list via '"
              + minMaxQuery
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static Object[] queryMinMax(Connection jdbc, TableId tableId, String columnName)
      throws SQLException {
    final String minMaxQuery =
        String.format(
            "SELECT MIN(%s), MAX(%s) FROM %s.%s",
            quote(columnName),
            quote(columnName),
            quote(tableId.getSchema()),
            quote(tableId.getTable()));
    try (Statement statement = jdbc.createStatement()) {
      ResultSet resultSet = statement.executeQuery(minMaxQuery);
      if (resultSet.next()) {
        Object[] objects = new Object[2];
        objects[0] = resultSet.getObject(1);
        objects[1] = resultSet.getObject(2);
        return objects;
      } else {
        throw new SQLException(
            String.format("No result returned after running query [%s]", minMaxQuery));
      }
    }
  }

  public static String quoteSchemaAndTable(TableId tableId) {
    StringBuilder quoted = new StringBuilder();

    if (tableId.getSchema() != null && !tableId.getSchema().isEmpty()) {
      quoted.append(quote(tableId.getSchema())).append(".");
    }

    quoted.append(quote(tableId.getTable()));
    return quoted.toString();
  }

  public static long queryRowNum(Connection jdbc, TableId tableId) throws SQLException {
    final String rowCountQuery =
        String.format(
            "select NUM_ROWS from all_tables where OWNER = '%s' and TABLE_NAME = '%s'",
            tableId.getSchema(), tableId.getTable());

    try (PreparedStatement statement = jdbc.prepareStatement(rowCountQuery)) {
      ResultSet resultSet = statement.executeQuery();
      if (resultSet.next()) {
        return resultSet.getLong(1);
      } else {
        throw new SQLException(
            String.format("No result returned after running query [%s]", rowCountQuery));
      }
    }
  }

  public static Object queryMin(
      Connection jdbc, TableId tableId, String columnName, Object excludedLowerBound)
      throws SQLException {
    final String minQuery =
        String.format(
            "SELECT MIN(%s) FROM %s WHERE %s > ?",
            quote(columnName), quoteSchemaAndTable(tableId), quote(columnName));
    try (PreparedStatement statement = jdbc.prepareStatement(minQuery)) {
      statement.setObject(1, excludedLowerBound);
      ResultSet resultSet = statement.executeQuery();
      if (resultSet.next()) {
        return resultSet.getObject(1);
      } else {
        throw new SQLException(
            String.format("No result returned after running query [%s]", minQuery));
      }
    }
  }

  public static Object queryNextChunkMax(
      Connection jdbc,
      TableId tableId,
      String splitColumnName,
      int chunkSize,
      Object includedLowerBound)
      throws SQLException {
    String quotedColumn = quote(splitColumnName);
    String query =
        String.format(
            "SELECT MAX(%s) FROM ("
                + "SELECT %s FROM %s WHERE %s >= ? ORDER BY %s ASC "
                + ") WHERE ROWNUM <= %s",
            quotedColumn,
            quotedColumn,
            quoteSchemaAndTable(tableId),
            quotedColumn,
            quotedColumn,
            chunkSize);
    try (PreparedStatement statement = jdbc.prepareStatement(query)) {
      statement.setObject(1, includedLowerBound);
      ResultSet resultSet = statement.executeQuery();
      if (resultSet.next()) {
        return resultSet.getObject(1);
      } else {
        throw new SQLException(String.format("No result returned after running query [%s]", query));
      }
    }
  }
}
