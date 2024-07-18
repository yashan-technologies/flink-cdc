package com.sics.flink.connector.yashandb.oracle2yashandb;

import com.sics.flink.connector.yashandb.BaseTest;
import com.sics.flink.connector.yashandb.config.Configuration;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class Oracle2YashanDBBaseTest extends BaseTest {

  protected Connection getOracleConn() throws SQLException {
    return DriverManager.getConnection(
        Configuration.oracleUrl, Configuration.oracleUserName, Configuration.oraclePassword);
  }

  @Override
  protected String formatSourceFlinkSql(String sql) {
    return String.format(
        sql,
        Configuration.oracleUrl,
        Configuration.oracleHostName,
        Configuration.oraclePort,
        Configuration.oracleUserName,
        Configuration.oraclePassword,
        Configuration.oracleDbName,
        Configuration.oracleDbName,
        Configuration.oracleUserName);
  }

  @Override
  protected String formatTargetFlinkSql(String sql) {
    return String.format(
        sql,
        Configuration.yashandbUrl,
        Configuration.yashandbUsername,
        Configuration.yashandbPassword,
        Configuration.yashandbUsername);
  }
}
