package com.sics.flink.connector.yashandb.cdc.sql;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestVarchar extends CdcTestBase {
  private static final TableId VARCHAR_TAB =
      new TableId(Configuration.yashandbUsername, "VARCHAR_TAB");
  private static final TableId VARCHAR_TAB_SINK =
      new TableId(Configuration.yashandbUsername, "VARCHAR_TAB_SINK");
  private static final String serverName = "test-char5";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + VARCHAR_TAB.getTable() + " values(?,?,?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table "
          + VARCHAR_TAB.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + VARCHAR_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + VARCHAR_TAB_SINK.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";

  private static final int COLUMN_COUNT = 5;

  static {
    targetData.add("'0','0                   ','0','0                   ','0',");
    targetData.add("'1','1                   ','1','1                   ','1',");
    targetData.add("'2','2                   ','2','2                   ','2',");
    targetData.add("'3','3                   ','3','3                   ','3',");
    targetData.add("'4','4                   ','4','4                   ','4',");
    targetData.add("'5','5                   ','5','5                   ','5',");
    targetData.add("'6','6                   ','6','6                   ','6',");
    targetData.add("'7','7                   ','7','7                   ','7',");
    targetData.add("'8','8                   ','8','8                   ','8',");
    targetData.add("'9','9                   ','9','9                   ','9',");
  }

  @BeforeEach
  public void setUp() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      statement.execute(CREATE_SOURCE_SQL);
      PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
      for (int i = 0; i < 4; i++) {
        for (int j = 0; j < COLUMN_COUNT; j++) {
          preparedStatement.setString(j + 1, String.valueOf(i));
        }
        preparedStatement.addBatch();
      }
      preparedStatement.executeBatch();
      connection.commit();
      statement.execute(ALTER_TABLE_SQL);

      statement.execute(CREATE_TARGET_SQL);
    }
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
            VARCHAR_TAB),
        createYashandbTargetSql(
            "create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING,"
                + "ID02 STRING,"
                + "ID03 STRING,"
                + "ID04 STRING,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            VARCHAR_TAB_SINK),
        "insert into Y_TEST6 select * from Y_TEST5");
  }

  @Test
  void testNumber() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    String querySql =
        "SELECT * from " + VARCHAR_TAB_SINK.getSchema() + "." + VARCHAR_TAB_SINK.getTable();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);
    boolean isHasData = false;
    Set<String> data = new HashSet<>();
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
      for (int i = 4; i < 10; i++) {
        for (int j = 0; j < COLUMN_COUNT; j++) {
          preparedStatement.setString(j + 1, String.valueOf(i));
        }
        preparedStatement.addBatch();
      }
      preparedStatement.executeBatch();

      Statement statement = connection.createStatement();
      for (int i = 0; i < 10; i++) {
        if (throwable != null) {
          throw throwable;
        }
        System.out.println(i);
        Thread.sleep(3000L);
        try (ResultSet resultSet = statement.executeQuery(querySql)) {
          while (resultSet.next()) {
            StringBuilder builder = new StringBuilder();
            isHasData = true;
            for (int j = 0; j < COLUMN_COUNT; j++) {
              builder.append("'").append(resultSet.getString(j + 1)).append("'").append(",");
            }
            data.add(builder.toString());
          }
        }
        if (data.size() >= 10) {
          break;
        }
      }
      if (throwable != null) {
        throw throwable;
      }
    }
    yashanDBCdcThread.interrupt();
    data.forEach(System.out::println);
    Assertions.assertEquals(targetData.size(), data.size());
    for (String str : data) {
      Assertions.assertTrue(targetData.contains(str), "not contain data:" + str);
    }
    Assertions.assertTrue(isHasData);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(VARCHAR_TAB, VARCHAR_TAB_SINK, serverName);
  }
}
