package com.sics.flink.connector.yashandb.cdc.y2yac.bigdata;

import com.sics.flink.connector.yashandb.cdc.y2yac.CdcTestBase;
import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.utils.DataCheckUtils;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class BigDataTest extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "BIG_DATA_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "BIG_DATA_SINK");
  private static final String serverName = "test-big-data";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?,?)";

  private static final String CREATE_SOURCE_SQL =
      "create table "
          + SOURCE_TAB.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + TARGET_TAB.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";

  private static final int COLUMN_COUNT = 5;

  private static final int sizeCount = 2000000;

  @BeforeEach
  public void setUp() throws SQLException {
    init();
    try {
      this.sourceStatement.execute(CREATE_SOURCE_SQL);
    } catch (SQLException e) {
      this.sourceStatement.execute("drop table " + SOURCE_TAB.getTable());
      this.sourceStatement.execute(CREATE_SOURCE_SQL);
    }
    preSnapshotData();
    sourceStatement.execute(ALTER_TABLE_SQL);

    try {
      targetStatement.execute(CREATE_TARGET_SQL);
    } catch (SQLException e) {
      this.targetStatement.execute("drop table " + TARGET_TAB.getTable());
      targetStatement.execute(CREATE_TARGET_SQL);
    }
  }

  private void preSnapshotData() throws SQLException {
    PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 0; i < 1000000; i++) {
      preparedStatement.setString(1, String.valueOf(i));
      preparedStatement.setString(2, String.valueOf(i));
      preparedStatement.setString(3, String.valueOf(i));
      preparedStatement.setString(4, String.valueOf(i));
      preparedStatement.setString(5, String.valueOf(i));
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    preparedStatement.close();
  }

  protected Thread createYashanDBCdcThread() {
    return super.createYashanDBCdcThread(
        createYashandbCdcSql(
            "create table Y_TEST5(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING,"
                + "ID02 STRING,"
                + "ID03 STRING,"
                + "ID04 STRING,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            serverName,
            SOURCE_TAB),
        createYashandbTargetSql(
            "create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING,"
                + "ID02 STRING,"
                + "ID03 STRING,"
                + "ID04 STRING,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            TARGET_TAB),
        "insert into Y_TEST6 select * from Y_TEST5");
  }

  @Override
  protected String createYashandbCdcSql(String createTable, String serverName, TableId tableId) {
    return createTable
        + "with(\n"
        + "\t'connector' = 'yashandb-cdc',\n"
        + "\t'url'='"
        + Configuration.yashandbUrl
        + "',\n"
        + "\t'hostname'='"
        + Configuration.yashandbHostname
        + "',\n"
        + "\t'port'='"
        + Configuration.yashandbPort
        + "',\n"
        + "\t'username'='"
        + Configuration.yashandbUsername
        + "',\n"
        + "\t'password'='"
        + Configuration.yashandbPassword
        + "',\n"
        + "\t'ystream.serverName'='"
        + serverName
        + "',\n"
        + "\t'schema-name'='"
        + tableId.getSchema()
        + "',\n"
        + "\t'scan.startup.mode'='initial',\n"
        + "\t'table-name'='"
        + tableId.getTable()
        + "');\n";
  }

  @Test
  void test() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);

    incrementData();
    waitDataSync(TARGET_TAB, sizeCount, yashanDBCdcThread);
    DataCheckUtils.assertData(
        throwable, SOURCE_TAB, TARGET_TAB, COLUMN_COUNT, sourceStatement, targetStatement);
  }

  private void incrementData() throws SQLException {
    PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 1000000; i < 2000000; i++) {
      preparedStatement.setString(1, String.valueOf(i));
      preparedStatement.setString(2, String.valueOf(i));
      preparedStatement.setString(3, String.valueOf(i));
      preparedStatement.setString(4, String.valueOf(i));
      preparedStatement.setString(5, String.valueOf(i));
      preparedStatement.addBatch();
      if (i % 1000 == 0) {
        preparedStatement.executeBatch();
      }
    }
    preparedStatement.executeBatch();
    preparedStatement.close();
  }

  @Override
  protected void waitDataSync(TableId targetTable, int dataCount, Thread yashanDBCdcThread)
      throws Throwable {
    for (int i = 0; i < 40; i++) {
      if (throwable != null) {
        throw throwable;
      }
      System.out.println(i);
      Thread.sleep(3000L);
      try (ResultSet resultSet =
          targetStatement.executeQuery("select count(*) from " + targetTable.getTable())) {
        while (resultSet.next()) {
          int size = resultSet.getInt(1);
          if (size >= dataCount) {
            yashanDBCdcThread.interrupt();
            return;
          }
        }
      }
    }
    if (throwable != null) {
      throw throwable;
    }
    yashanDBCdcThread.interrupt();
  }

  protected void assertData() throws Throwable {
    for (int i = 0; i < 40; i++) {
      if (throwable != null) {
        throw throwable;
      }
      System.out.println(i);
      Thread.sleep(3000L);
      long sum = 0;
      try (ResultSet resultSet =
          targetStatement.executeQuery("select count(*) from " + TARGET_TAB.getTable())) {
        while (resultSet.next()) {
          sum = resultSet.getLong(1);
        }
      }
      if (sum >= 2000000) {
        break;
      }
    }
    if (throwable != null) {
      throw throwable;
    }
    Map<String, String> sourceDataMap = new HashMap<>();
    try (ResultSet resultSet =
        sourceStatement.executeQuery("select * from " + SOURCE_TAB.getTable())) {
      while (resultSet.next()) {
        String col1 = resultSet.getString(1);
        String col2 = resultSet.getString(2);
        String col3 = resultSet.getString(3);
        String col4 = resultSet.getString(4);
        String col5 = resultSet.getString(5);
        sourceDataMap.put(col1, col2 + "," + col3 + "," + col4 + "," + col5);
      }
    }

    try (ResultSet resultSet =
        targetStatement.executeQuery("select * from " + TARGET_TAB.getTable())) {
      while (resultSet.next()) {
        String col1 = resultSet.getString(1);
        String col2 = resultSet.getString(2);
        String col3 = resultSet.getString(3);
        String col4 = resultSet.getString(4);
        String col5 = resultSet.getString(5);
        String value = col2 + "," + col3 + "," + col4 + "," + col5;
        Assertions.assertTrue(sourceDataMap.containsKey(col1), "not contain key :" + col1);
        String originValue = sourceDataMap.get(col1);
        Assertions.assertEquals(originValue, value);
      }
    }
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, serverName);
  }
}
