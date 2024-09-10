package com.sics.flink.connector.yashandb.oracle2yashandb.cdb;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.oracle2yashandb.CdbBaseTest;
import java.io.IOException;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;

public class TestLob extends CdbBaseTest {
  private final String selectCount = "select * from TEST5";
  private final int targetSum = 1;

  @Before
  public void before() throws SQLException, IOException, ClassNotFoundException {
    if (Configuration.skipOracleTest) {
      return;
    }
    Class.forName("com.yashandb.jdbc.Driver");
    path = this.getClass().getClassLoader().getResource("").getPath() + "/oracle2yashandb/cdb/lob/";
    sourceSql = path + "oracle.sql";
    clearSourceSql = path + "clearOracle.sql";
    sourceFlinkSql = path + "oracleflink.sql";
    this.targetSql = path + "yashandb.sql";
    this.clearTargetSql = path + "clearYashanDB.sql";
    this.targetFlinkSql = path + "yashandbFlink.sql";
    this.insertSql = "insert into Y_TEST5 select * from O_TEST5";
    this.sourceConn =
        DriverManager.getConnection(
            Configuration.oracleUrl, Configuration.oracleUserName, Configuration.oraclePassword);
    this.sourceStmt = sourceConn.createStatement();
    this.sourceStmt.execute("truncate table LOG_MINING_FLUSH");
    this.targetConn =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword);
    this.targetStmt = targetConn.createStatement();

    prePrepare(sourceStmt, sourceSql);
    prePrepare(targetStmt, targetSql);
    createThread();
  }

  @Disabled("oracle-cdc的lob有bug")
  @Test
  public void test() throws Exception {
    if (Configuration.skipOracleTest) {
      return;
    }
    thread.start();
    int sa = 0;
    while (sa < 30) {
      ResultSet resultSet = targetStmt.executeQuery(selectCount);
      if (resultSet.next()) {
        String s1 = resultSet.getString(1);
        String s2 = resultSet.getString(2);
        String s3 = resultSet.getString(3);
        String s4 = resultSet.getString(4);
        String s5 = resultSet.getString(5);
        Assertions.assertEquals("1 2 2 12 {}", s1 + " " + s2 + " " + s3 + " " + s4 + " " + s5);
        break;
      }
      System.out.println(sa);
      sa++;
      Thread.sleep(3000);
    }
    Assertions.assertTrue(sa < 30);
  }
}
