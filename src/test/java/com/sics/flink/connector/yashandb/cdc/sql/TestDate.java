package com.sics.flink.connector.yashandb.cdc.sql;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 测试yashandb-cdc数值类型：TINYINT，SMALLINT，INT，BIGINT，FLOAT，DOUBLE，NUMBER，BIT */
public class TestDate extends CdcTestBase {
  private static final TableId SOURCE_TAB = new TableId(Configuration.yashandbUsername, "DATE_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "DATE_TAB_SINK");
  private static final String SERVER_NAME = "test-date";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table "
          + SOURCE_TAB.getTable()
          + "(ID INT primary key,ID01 DATE,ID02 TIME,"
          + "ID03 TIMESTAMP)";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + TARGET_TAB.getTable()
          + "(ID INT primary key,ID01 DATE,ID02 TIME,"
          + "ID03 TIMESTAMP)";

  private static final int COLUMN_COUNT = 4;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  static {
    targetData.add("'0','null','null','null',");
    targetData.add("'1','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'2','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'3','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'4','null','null','null',");
    targetData.add("'5','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'6','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'7','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'8','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
    targetData.add("'9','2022-01-01','12:00:09.000000','2023-12-02 12:23:56.0',");
  }

  @BeforeEach
  public void setUp() throws SQLException {
    init();
    try {
      this.statement.execute(CREATE_SOURCE_SQL);
    } catch (SQLException e) {
      this.statement.execute("drop table " + SOURCE_TAB.getTable());
      this.statement.execute(CREATE_SOURCE_SQL);
    }
    PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 0; i < 4; i++) {
      preparedStatement.setString(1, String.valueOf(i));
      if (i == 0) {
        preparedStatement.setDate(2, null);
        preparedStatement.setTime(3, null);
        preparedStatement.setTimestamp(4, null);
      } else {
        preparedStatement.setString(2, "2022-01-01");
        preparedStatement.setTime(3, Time.valueOf("12:00:09"));
        preparedStatement.setTimestamp(4, Timestamp.valueOf("2023-12-2 12:23:56"));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    statement.execute(ALTER_TABLE_SQL);

    try {
      statement.execute(CREATE_TARGET_SQL);
    } catch (SQLException e) {
      this.statement.execute("drop table " + TARGET_TAB.getTable());
      statement.execute(CREATE_TARGET_SQL);
    }
  }

  protected Thread createYashanDBCdcThread() {
    return super.createYashanDBCdcThread(
        createYashandbCdcSql(
            "      create table Y_TEST5(\n"
                + "\tID INT ,\n"
                + "\tID01 TIMESTAMP,"
                + "ID02 TIME,"
                + "ID03 TIMESTAMP,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 TIMESTAMP,"
                + "ID02 TIME,"
                + "ID03 TIMESTAMP,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            TARGET_TAB),
        "insert into Y_TEST6 select * from Y_TEST5");
  }

  @Test
  void testNumber() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);
    Set<String> data = new HashSet<>();
    PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 4; i < 10; i++) {
      preparedStatement.setString(1, String.valueOf(i));
      if (i == 4) {
        preparedStatement.setDate(2, null);
        preparedStatement.setTime(3, null);
        preparedStatement.setTimestamp(4, null);
      } else {
        preparedStatement.setString(2, "2022-01-01");
        preparedStatement.setTime(3, Time.valueOf("12:00:09"));
        preparedStatement.setTimestamp(4, Timestamp.valueOf("2023-12-2 12:23:56"));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    System.out.println("增量插入完成");
    assertData(SELECT_TARGET_SQL, COLUMN_COUNT, data, targetData, yashanDBCdcThread);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, SERVER_NAME);
  }
}
