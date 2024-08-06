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

/** 测试yashandb-cdc数值类型：TINYINT，SMALLINT，INT，BIGINT，FLOAT，DOUBLE，NUMBER，BIT */
public class TestNumber extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "NUMBER_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "NUMBER_TAB_SINK");
  private static final String SERVER_NAME = "test-number5";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?,?,?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table "
          + SOURCE_TAB.getTable()
          + "(ID INT primary key,ID01 TINYINT,ID02 SMALLINT,"
          + "ID03 BIGINT,ID04 FLOAT,ID05 DOUBLE,ID06 NUMBER, ID07 BIT(10))";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + TARGET_TAB.getTable()
          + "(ID INT primary key,ID01 TINYINT,ID02 SMALLINT,"
          + "ID03 BIGINT,ID04 FLOAT,ID05 DOUBLE,ID06 NUMBER, ID07 BIT(10))";

  private static final int COLUMN_COUNT = 8;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  static {
    targetData.add("'0','0','0','0','0.0','0.0','0','0',");
    targetData.add("'1','1','1','1','1.0','1.0','1','1',");
    targetData.add("'2','2','2','2','2.0','2.0','2','10',");
    targetData.add("'3','3','3','3','3.0','3.0','3','11',");
    targetData.add("'4','4','4','4','4.0','4.0','4','100',");
    targetData.add("'5','5','5','5','5.0','5.0','5','101',");
    targetData.add("'6','6','6','6','6.0','6.0','6','110',");
    targetData.add("'7','7','7','7','7.0','7.0','7','111',");
    targetData.add("'8','8','8','8','8.0','8.0','8','1000',");
    targetData.add("'9','9','9','9','9.0','9.0','9','1001',");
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
      for (int j = 0; j < COLUMN_COUNT; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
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
                + "\tID01 TINYINT,"
                + "ID02 SMALLINT,"
                + "ID03 BIGINT,"
                + "ID04 FLOAT,"
                + "ID05 DOUBLE, "
                + "ID06 DECIMAL, "
                + "ID07 bytes, "
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 TINYINT,"
                + "ID02 SMALLINT,"
                + "ID03 BIGINT,"
                + "ID04 FLOAT,"
                + "ID05 DOUBLE, "
                + "ID06 DECIMAL, "
                + "ID07 bytes, "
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
      for (int j = 0; j < COLUMN_COUNT; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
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
