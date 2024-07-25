package com.sics.flink.connector.yashandb.metadata;

import java.io.Serializable;

public class TableColumn implements Serializable {
  private static final long serialVersionUID = 1L;
  private final String colName;
  private final Integer colType;

  public TableColumn(String colName, Integer colType) {
    this.colName = colName;
    this.colType = colType;
  }

  public String getColName() {
    return colName;
  }

  public Integer getColType() {
    return colType;
  }

  @Override
  public String toString() {
    return "TableColumn{" + "colName='" + colName + '\'' + ", colType=" + colType + '}';
  }
}
