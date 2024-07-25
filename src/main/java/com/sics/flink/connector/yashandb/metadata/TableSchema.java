package com.sics.flink.connector.yashandb.metadata;

import com.sics.ystream.metadata.TableMetadata;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class TableSchema implements Serializable {
  private static final long serialVersionUID = 1L;
  private final TableId tableId;
  private final List<TableColumn> columnList;

  private List<String> primaryColumns;

  public TableSchema(TableId tableId, List<TableColumn> columnList) {
    this.tableId = tableId;
    this.columnList = columnList;
  }

  public TableSchema(TableId tableId, List<TableColumn> columnList, List<String> primaryColumns) {
    this.tableId = tableId;
    this.columnList = columnList;
    this.primaryColumns = primaryColumns;
  }

  public TableId getTableId() {
    return tableId;
  }

  public List<TableColumn> getColumnList() {
    return columnList;
  }

  public List<String> getPrimaryColumns() {
    return primaryColumns;
  }

  public void setPrimaryColumns(List<String> primaryColumns) {
    this.primaryColumns = primaryColumns;
  }

  @Override
  public String toString() {
    return "TableSchema{"
        + "tableId="
        + tableId
        + ", columnList="
        + columnList
        + ", primaryColumns="
        + primaryColumns
        + '}';
  }

  public static TableSchema of(TableId tableId, TableMetadata tableMetadata) {
    if (tableMetadata == null) {
      return new TableSchema(tableId, null, null);
    }
    Map<String, Integer> primaryKeys = tableMetadata.getPrimaryKeys();
    List<TableColumn> columnList = new ArrayList<>();
    tableMetadata
        .getColumns()
        .forEach(
            column -> {
              if (!column.isDeleted()) {
                columnList.add(new TableColumn(column.getColumnName(), column.getDataType()));
              }
            });
    return new TableSchema(tableId, columnList, new ArrayList<>(primaryKeys.keySet()));
  }
}
