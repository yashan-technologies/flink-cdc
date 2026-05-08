package com.sics.flink.connector.yashandb.metadata;

import java.io.Serializable;
import java.util.Objects;

public class TableId implements Serializable {
  private static final long serialVersionUID = 1L;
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
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    TableId tableId = (TableId) o;

    if (!Objects.equals(schema, tableId.schema)) {
      return false;
    }
    return Objects.equals(table, tableId.table);
  }

  @Override
  public int hashCode() {
    int result = schema != null ? schema.hashCode() : 0;
    result = 31 * result + (table != null ? table.hashCode() : 0);
    return result;
  }

  @Override
  public String toString() {
    return "TableId{" + "schema='" + schema + '\'' + ", table='" + table + '\'' + '}';
  }
}
