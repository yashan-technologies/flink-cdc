package com.sics.flink.connector.yashandb.oracle2yashandb.pdb;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.oracle2yashandb.Oracle2YashanDBBaseTest;
import com.sics.flink.connector.yashandb.oracle2yashandb.PdbBaseTest;
import java.io.IOException;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;

import com.sics.flink.connector.yashandb.oracle2yashandb.PdbBaseTest;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;

public class TestVarchar extends PdbBaseTest {

  private final String selectCount = "select count(*) from TEST1";
  private final int targetSum = 9;

  @Before
  public void before() throws SQLException, IOException, ClassNotFoundException {
    Class.forName("com.yashandb.jdbc.Driver");
    path =
        this.getClass().getClassLoader().getResource("").getPath()
            + "/oracle2yashandb/pdb/varchar/";
    sourceSql = path + "oracle.sql";
    clearSourceSql = path + "clearOracle.sql";
    sourceFlinkSql = path + "oracleflink.sql";
    this.targetSql = path + "yashandb.sql";
    this.clearTargetSql = path + "clearYashanDB.sql";
    this.targetFlinkSql = path + "yashandbFlink.sql";
    this.insertSql = "insert into Y_TEST1 select * from O_TEST1";
    this.sourceConn = getOracleConn();
    this.sourceStmt = sourceConn.createStatement();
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

  @Test
  public void test() throws Exception {
    thread.start();
    Thread.sleep(Configuration.threadSleep);
    ResultSet resultSet = targetStmt.executeQuery(selectCount);
    if (resultSet.next()) {
      Integer sum = resultSet.getInt(1);
      Assertions.assertEquals(targetSum, sum);
    } else {
      assert false;
    }
  }
}
