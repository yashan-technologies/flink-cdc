package com.sics.flink.connector.yashandb.constant;

/** Constant class. */
public class Constant {
  private Constant() {}

  public static final String QUERY_UDT_TYPE_SQL =
      "select COLUMN_NAME,DATA_TYPE,DATA_TYPE_OWNER from ALL_TAB_COLUMNS where OWNER = '%s' and TABLE_NAME = '%s'";

  public static final String YASHANDB_DRIVER = "YashanDB JDBC Driver";
  public static final boolean IS_BATCH_ERROR = Boolean.TRUE;
  public static final String YASHANDB_DRIVER_CLASS = "com.yashandb.jdbc.Driver";
  public static final String YASHANDB_URL = "jdbc:yasdb://%s:%s/%s";

  public static final char QUOTE_CHAR = '"';

  public static final int YSTREAM_LIMIT_SIZE = 32;
}
