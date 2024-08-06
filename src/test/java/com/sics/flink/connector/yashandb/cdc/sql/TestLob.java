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

/** 测试yashandb-cdc数值类型：BLOB, CLOB, NCLOB */
class TestLob extends CdcTestBase {
  private static final TableId SOURCE_TAB = new TableId(Configuration.yashandbUsername, "LOB_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "LOB_TAB_SINK");
  private static final String SERVER_NAME = "test-lob";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table "
          + SOURCE_TAB.getTable()
          + "(ID INT primary key,ID01 BLOB,ID02 CLOB,ID03 NCLOB)";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + TARGET_TAB.getTable()
          + "(ID INT primary key,ID01 BLOB,ID02 CLOB,ID03 NCLOB)";

  private static final int COLUMN_COUNT = 4;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  static {
    targetData.add("'0','null','null','null',");
    targetData.add("'1','0123','clob','nclob',");
    targetData.add("'2','45','45','nclob',");
    targetData.add("'3','0123','clob','45',");
    targetData.add("'4','null','null','null',");
    targetData.add("'5','0123','clob','nclob',");
    targetData.add("'6','0123','clob','nclob',");
    targetData.add("'7','0123','clob','nclob',");
    targetData.add("'9','0123','clob','nclob',");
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
        preparedStatement.setString(4, null);
      } else {
        preparedStatement.setString(2, "123");
        preparedStatement.setString(3, "clob");
        preparedStatement.setString(4, "nclob");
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
                + "\tID01 bytes,"
                + "ID02 STRING,"
                + "ID03 STRING,"
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 bytes,"
                + "ID02 STRING,"
                + "ID03 STRING,"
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
        preparedStatement.setString(4, null);
      } else {
        preparedStatement.setString(2, "123");
        preparedStatement.setString(3, "clob");
        preparedStatement.setString(4, "nclob");
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    statement.execute("update " + SOURCE_TAB.getTable() + " set ID01 = '45' where ID = 2");
    statement.execute("update " + SOURCE_TAB.getTable() + " set ID02 = '45' where ID = 2");
    statement.execute("update " + SOURCE_TAB.getTable() + " set ID03 = '45' where ID = 3");
    statement.execute("delete from " + SOURCE_TAB.getTable() + " where ID = 8");
    System.out.println("增量插入完成");
    assertData(SELECT_TARGET_SQL, COLUMN_COUNT, data, targetData, yashanDBCdcThread);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, SERVER_NAME);
  }
}
