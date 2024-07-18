package com.sics.flink.connector.yashandb.oracle2yashandb.oracle11g;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.oracle2yashandb.Oracle2YashanDBBaseTest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class Oracle11gBase extends Oracle2YashanDBBaseTest {

  @Override
  protected Connection getOracleConn() throws SQLException {
    return DriverManager.getConnection(
        Configuration.oracle11Url, Configuration.oracle11UserName, Configuration.oracle11Password);
  }

  @Override
  protected String formatSourceFlinkSql(String sql) {
    return String.format(
        sql,
        Configuration.oracle11HostName,
        Configuration.oracle11Port,
        Configuration.oracle11UserName,
        Configuration.oracle11Password,
        Configuration.oracle11DbName,
        Configuration.oracle11UserName);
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
