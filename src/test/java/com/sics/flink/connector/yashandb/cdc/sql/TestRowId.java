package com.sics.flink.connector.yashandb.cdc.sql;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 测试yashandb-cdc数值类型：ROWID、UROWID */
class TestRowId extends CdcTestBase {
  private static final TableId SOURCE_TAB = new TableId(Configuration.yashandbUsername, "ROW_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "ROW_TAB_SINK");
  private static final String SERVER_NAME = "test-row";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table " + SOURCE_TAB.getTable() + "(ID INT primary key,ID01 ROWID,ID02 UROWID)";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table " + TARGET_TAB.getTable() + "(ID INT primary key,ID01 ROWID,ID02 UROWID)";

  private static final int COLUMN_COUNT = 3;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  static {
    targetData.add("'0','null','null',");
    targetData.add("'1','123:23:34:43:33','0123',");
    targetData.add("'2','6767:23:34:43:33','0123',");
    targetData.add("'4','null','null',");
    targetData.add("'5','123:23:34:43:33','0789',");
    targetData.add("'6','123:23:34:43:33','0123',");
    targetData.add("'7','123:23:34:43:33','0123',");
    targetData.add("'9','123:23:34:43:33','0123',");
    targetData.add("'11','123:23:34:43:33','0123',");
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
        preparedStatement.setString(2, null);
        preparedStatement.setString(3, null);
      } else {
        preparedStatement.setString(2, "123:23:34:43:33");
        preparedStatement.setString(3, "123");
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
                + "\tID01 STRING,"
                + "\tID02 bytes,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING,"
                + "\tID02 bytes,"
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
        preparedStatement.setString(2, null);
        preparedStatement.setString(3, null);
      } else {
        preparedStatement.setString(2, "123:23:34:43:33");
        preparedStatement.setString(3, "123");
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    statement.execute(
        "update " + SOURCE_TAB.getTable() + " set ID01 = '6767:23:34:43:33' where ID = 2");
    statement.execute("update " + SOURCE_TAB.getTable() + " set ID02 = '789' where ID = 5");
    statement.execute("update " + SOURCE_TAB.getTable() + " set ID = 11 where ID = 3");
    statement.execute("delete from " + SOURCE_TAB.getTable() + " where ID = 8");
    System.out.println("增量插入完成");
    assertData(SELECT_TARGET_SQL, COLUMN_COUNT, data, targetData, yashanDBCdcThread);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, SERVER_NAME);
  }
}
