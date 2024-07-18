package com.sics.flink.connector.yashandb.oracle2yashandb;

import com.sics.flink.connector.yashandb.config.Configuration;

public class CdbBaseTest extends Oracle2YashanDBBaseTest {

  @Override
  protected String formatSourceFlinkSql(String sql) {
    return String.format(
        sql,
        Configuration.oracleHostName,
        Configuration.oraclePort,
        Configuration.oracleUserName,
        Configuration.oraclePassword,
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
