package com.sics.flink.connector.yashandb.metadata;

public class TableId {
  private final String schema;
  private final String table;

  public TableId(String schema, String table) {
    this.schema = schema;
    this.table = table;
  }

  public String getSchema() {
    return schema;
  }

  public String getTable() {
    return table;
  }

  @Override
  public String toString() {
    return "TableId{" + "schema='" + schema + '\'' + ", table='" + table + '\'' + '}';
  }
}
