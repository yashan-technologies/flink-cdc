package com.sics.flink.connector.yashandb.cdc.y2yac.latest;

import com.sics.flink.connector.yashandb.cdc.y2yac.CdcTestBase;
import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.utils.DataCheckUtils;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestVarchar extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "VARCHAR_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "VARCHAR_TAB_SINK");
  private static final String serverName = "test-char-latest";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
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

  private static final int sizeCount = 11;

  static {
    targetData.add("'1','1                   ','1','1                   ','1',");
    targetData.add("'2','test                ','2','2                   ','2',");
    targetData.add("'4','4                   ','4','4                   ','4',");
    targetData.add("'5','5                   ','iddhh','5                   ','5',");
    targetData.add("'6','6                   ','6','6                   ','6',");
    targetData.add("'7','7                   ','7','7                   ','7',");
    targetData.add("'9','9                   ','9','9                   ','9',");
    targetData.add("'11','3                   ','3','3                   ','3',");
  }

  @BeforeEach
  public void setUp() throws SQLException {
    init();
    try {
      this.sourceStatement.execute(CREATE_SOURCE_SQL);
    } catch (SQLException e) {
      this.sourceStatement.execute("drop table " + SOURCE_TAB.getTable());
      this.sourceStatement.execute(CREATE_SOURCE_SQL);
    }

    sourceStatement.execute(ALTER_TABLE_SQL);

    try {
      targetStatement.execute(CREATE_TARGET_SQL);
    } catch (SQLException e) {
      this.targetStatement.execute("drop table " + TARGET_TAB.getTable());
      targetStatement.execute(CREATE_TARGET_SQL);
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
        + "\t'scan.startup.mode'='latest-offset',\n"
        + "\t'table-name'='"
        + tableId.getTable()
        + "');\n";
  }

  @Test
  void test() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);
    Set<String> data = new HashSet<>();
    PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 1; i < 10; i++) {
      for (int j = 0; j < COLUMN_COUNT; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    sourceStatement.execute("update " + SOURCE_TAB.getTable() + " set ID01 = 'test' where ID = 2");
    sourceStatement.execute("update " + SOURCE_TAB.getTable() + " set ID02 = 'iddhh' where ID = 5");
    sourceStatement.execute("update " + SOURCE_TAB.getTable() + " set ID = 11 where ID = 3");
    sourceStatement.execute("delete from " + SOURCE_TAB.getTable() + " where ID = 8");
    sourceStatement.execute(
        "insert into " + SOURCE_TAB.getTable() + " values(15,'uiu','ioio','大家四十','dshj')");
    sourceStatement.execute(
        "insert into " + SOURCE_TAB.getTable() + " values(16,'uiu','ioio','大家四十','dshj')");
    waitDataSync(TARGET_TAB, sizeCount, yashanDBCdcThread);
    DataCheckUtils.assertData(
        throwable, SOURCE_TAB, TARGET_TAB, COLUMN_COUNT, sourceStatement, targetStatement);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, serverName);
  }
}
