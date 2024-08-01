package com.sics.flink.connector.yashandb.oracle2yashandb;

import com.sics.flink.connector.yashandb.config.Configuration;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class PdbBaseTest extends Oracle2YashanDBBaseTest {
    @Override
    protected Connection getOracleConn() throws SQLException {
        return DriverManager.getConnection(
                Configuration.oraclePdbUrl, Configuration.oracleUserName, Configuration.oraclePassword);
    }

    @Override
    protected String formatSourceFlinkSql(String sql) {
        return String.format(
                sql,
                Configuration.oraclePdbUrl,
                Configuration.oracleHostName,
                Configuration.oraclePort,
                Configuration.oracleUserName,
                Configuration.oraclePassword,
                Configuration.oracleDbNamePdb,
                Configuration.oracleDbNamePdb,
                Configuration.oracleUserName);
    }
}
