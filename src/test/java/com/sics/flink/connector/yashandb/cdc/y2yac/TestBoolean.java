package com.sics.flink.connector.yashandb.cdc.y2yac;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.utils.DataCheckUtils;
import com.yashandb.jdbc.YasTypes;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 测试yashandb-cdc数值类型：BOOLEAN */
class TestBoolean extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "BOOLEAN_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "BOOLEAN_TAB_SINK");
  private static final String SERVER_NAME = "test-boolean5";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?)";

  private static final String CREATE_SOURCE_SQL =
      "create table " + SOURCE_TAB.getTable() + "(ID INT primary key,ID01 BOOLEAN)";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table " + TARGET_TAB.getTable() + "(ID INT primary key,ID01 BOOLEAN)";

  private static final int COLUMN_COUNT = 2;

  private static final int sizeCount = 10;

  @BeforeEach
  public void setUp() throws SQLException {
    try {
      init();
      try {
        this.sourceStatement.execute(CREATE_SOURCE_SQL);
      } catch (SQLException e) {
        this.sourceStatement.execute("drop table " + SOURCE_TAB.getTable());
        this.sourceStatement.execute(CREATE_SOURCE_SQL);
      }
      PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
      for (int i = 0; i < 4; i++) {
        preparedStatement.setString(1, String.valueOf(i));
        if (i == 0) {
          preparedStatement.setNull(2, YasTypes.BOOLEAN);
        } else if (i % 2 == 0) {
          preparedStatement.setBoolean(2, true);
        } else {
          preparedStatement.setBoolean(2, false);
        }
        preparedStatement.addBatch();
      }
      preparedStatement.executeBatch();
      sourceStatement.execute(ALTER_TABLE_SQL);

      try {
        targetStatement.execute(CREATE_TARGET_SQL);
      } catch (SQLException e) {
        this.targetStatement.execute("drop table " + TARGET_TAB.getTable());
        targetStatement.execute(CREATE_TARGET_SQL);
      }
    } catch (SQLException e) {
      e.printStackTrace();
    }
  }

  protected Thread createYashanDBCdcThread() {
    return super.createYashanDBCdcThread(
        createYashandbCdcSql(
            "      create table Y_TEST5(\n"
                + "\tID INT ,\n"
                + "\tID01 BOOLEAN, "
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 BOOLEAN, "
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            TARGET_TAB),
        "insert into Y_TEST6 select * from Y_TEST5");
  }

  @Test
  void test() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);
    PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 4; i < 10; i++) {
      preparedStatement.setString(1, String.valueOf(i));
      if (i == 4) {
        preparedStatement.setNull(2, YasTypes.BOOLEAN);
      } else if (i % 2 == 0) {
        preparedStatement.setBoolean(2, true);
      } else {
        preparedStatement.setBoolean(2, false);
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    System.out.println("增量插入完成");
    waitDataSync(TARGET_TAB, sizeCount, yashanDBCdcThread);
    DataCheckUtils.assertData(
        throwable, SOURCE_TAB, TARGET_TAB, COLUMN_COUNT, sourceStatement, targetStatement);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, SERVER_NAME);
  }
}
