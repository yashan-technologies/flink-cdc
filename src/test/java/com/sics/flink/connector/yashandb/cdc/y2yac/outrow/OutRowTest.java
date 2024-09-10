package com.sics.flink.connector.yashandb.cdc.y2yac.outrow;

import com.sics.flink.connector.yashandb.cdc.y2yac.CdcTestBase;
import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** test lob outrow. */
class OutRowTest extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "OUT_ROW_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "OUT_ROW_TAB_SINK");
  private static final String SERVER_NAME = "test-outrow";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?)";
  private static final Set<String> targetData = new HashSet<>();
  private static final String CREATE_SOURCE_SQL =
      "create table " + SOURCE_TAB.getTable() + "(ID INT primary key,ID01 CLOB,ID02 BLOB)";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table " + TARGET_TAB.getTable() + "(ID INT primary key,ID01 CLOB,ID02 BLOB)";

  private static final int COLUMN_COUNT = 3;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  public static String createLobData(int size) {
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < size; i++) {
      builder.append(i);
    }
    return builder.toString();
  }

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
      String lobData = createLobData(10000);

      // insert snapshot data
      PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);

      for (int i = 0; i < 4; i++) {
        preparedStatement.setString(1, String.valueOf(i));
        if (i == 0) {
          targetData.add("'" + i + "','null','null',");
          preparedStatement.setString(2, null);
          preparedStatement.setString(3, null);
        } else {
          if (i != 3) {
            targetData.add("'" + i + "','" + lobData + "','" + stringToHexString(lobData) + "',");
          }
          preparedStatement.setString(2, lobData);
          preparedStatement.setBytes(3, lobData.getBytes());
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

  public static String stringToHexString(String str) {
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < str.length(); i++) {
      String hexString = Integer.toHexString(str.charAt(i));
      builder.append(hexString);
    }
    return builder.toString();
  }

  protected Thread createYashanDBCdcThread() {
    return super.createYashanDBCdcThread(
        createYashandbCdcSql(
            "      create table Y_TEST5(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING, "
                + "\tID02 bytes, "
                + "PRIMARY KEY(ID) NOT ENFORCED\n"
                + ")",
            SERVER_NAME,
            SOURCE_TAB),
        createYashandbTargetSql(
            "      create table Y_TEST6(\n"
                + "\tID INT ,\n"
                + "\tID01 STRING, "
                + "\tID02 bytes, "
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
    Set<String> data = new HashSet<>();
    PreparedStatement preparedStatement = sourceConnection.prepareStatement(INSERT_DATA_SQL);
    String lobData = createLobData(10000);
    // insert increment data
    for (int i = 4; i < 10; i++) {

      preparedStatement.setString(1, String.valueOf(i));
      if (i == 4) {
        targetData.add("'" + i + "','null','null',");
        preparedStatement.setString(2, null);
        preparedStatement.setString(3, null);
      } else {
        if (i != 7 && i != 5 && i != 8 && i != 6) {
          targetData.add("'" + i + "','" + lobData + "','" + stringToHexString(lobData) + "',");
        }
        preparedStatement.setString(2, lobData);

        preparedStatement.setBytes(3, lobData.getBytes());
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    String updateLobData = createLobData(12000);
    // update all lob data
    PreparedStatement updateStmt =
        sourceConnection.prepareStatement(
            "update " + SOURCE_TAB.getTable() + " set ID01 = ? , ID02 = ? where ID = ?");
    updateStmt.setString(1, updateLobData);
    updateStmt.setBytes(2, updateLobData.getBytes());
    updateStmt.setInt(3, 3);
    targetData.add(
        "'" + 3 + "','" + updateLobData + "','" + stringToHexString(updateLobData) + "',");
    updateStmt.addBatch();
    updateStmt.setString(1, updateLobData);
    updateStmt.setBytes(2, updateLobData.getBytes());
    updateStmt.setInt(3, 7);
    targetData.add(
        "'" + 7 + "','" + updateLobData + "','" + stringToHexString(updateLobData) + "',");
    updateStmt.addBatch();
    updateStmt.executeBatch();
    // delete data
    sourceStatement.execute("delete from " + SOURCE_TAB.getTable() + " where ID = 5");
    // update single lob data
    String updateLobData1 = createLobData(13000);
    PreparedStatement updateStmt1 =
        sourceConnection.prepareStatement(
            "update " + SOURCE_TAB.getTable() + " set ID01 = ? where ID = ?");
    updateStmt1.setString(1, updateLobData1);
    updateStmt1.setInt(2, 8);
    updateStmt1.addBatch();
    updateStmt1.executeBatch();
    targetData.add("'" + 8 + "','" + updateLobData1 + "','" + stringToHexString(lobData) + "',");
    // update primary key
    sourceStatement.execute("update " + SOURCE_TAB.getTable() + " set ID = 11 where ID = 6");
    targetData.add("'" + 11 + "','" + lobData + "','" + stringToHexString(lobData) + "',");
    assertData(SELECT_TARGET_SQL, COLUMN_COUNT, data, targetData, yashanDBCdcThread);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, SERVER_NAME);
  }
}
