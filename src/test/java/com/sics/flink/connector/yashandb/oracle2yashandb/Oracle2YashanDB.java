package com.sics.flink.connector.yashandb.oracle2yashandb;

import com.sics.flink.connector.yashandb.BaseTest;
import com.sics.flink.connector.yashandb.config.Configuration;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Oracle2YashanDB extends BaseTest {
  private static final Logger logger = LoggerFactory.getLogger(Oracle2YashanDB.class);

  private Connection oracleConn;
  private Statement oracleStatement;
  private final String path = this.getClass().getClassLoader().getResource("").getPath();
  private String oracleSql = path + "/oracle2yashandb/oracle19.sql";

  private String clearOracleSql = path + "/oracle2yashandb/clearOracle19.sql";
  private StreamTableEnvironment tableEnvironment;
  private String flinkSql = path + "/oracle2yashandb/oracleflink.sql";

  // yashandb
  private Connection yashandbConn;
  private Statement yashandbStatement;
  private String yashandbSql = path + "/oracle2yashandb/yashandb.sql";

  private String clearYashandbSql = path + "/oracle2yashandb/clearYashanDB.sql";
  private String yashandbFlinkSql = path + "/oracle2yashandb/yashandbFlink.sql";
  private Thread thread;
  private final StreamExecutionEnvironment env =
      StreamExecutionEnvironment.getExecutionEnvironment();

  @Before
  public void before() throws SQLException, IOException, ClassNotFoundException {
    Class<?> aClass = Class.forName("com.yashandb.jdbc.Driver");
    oracleConn =
        DriverManager.getConnection(
            Configuration.oracleUrl, Configuration.oracleUserName, Configuration.oraclePassword);
    yashandbConn =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword);
    oracleStatement = oracleConn.createStatement();
    yashandbStatement = yashandbConn.createStatement();
    prePrepare(oracleStatement, oracleSql);
    prePrepare(yashandbStatement, yashandbSql);
    EnvironmentSettings settings = EnvironmentSettings.inStreamingMode().newInstance().build();
    tableEnvironment = StreamTableEnvironment.create(env, settings);
  }

  @Test
  public void test() throws Exception {
    List<String> flinkSql = readSQLStatements(this.flinkSql);
    for (int i = 0; i < flinkSql.size(); i++) {
      tableEnvironment.executeSql(
          String.format(
              flinkSql.get(i),
              Configuration.oracleHostName,
              Configuration.oraclePort,
              Configuration.oracleUserName,
              Configuration.oraclePassword,
              Configuration.oracleDbName,
              Configuration.oracleUserName));
    }

    List<String> yashandbFlinkSql = readSQLStatements(this.yashandbFlinkSql);
    for (int i = 0; i < yashandbFlinkSql.size(); i++) {
      String format =
          String.format(
              yashandbFlinkSql.get(i),
              Configuration.yashandbUrl,
              Configuration.yashandbUsername,
              Configuration.yashandbPassword,
              Configuration.yashandbUsername);
      tableEnvironment.executeSql(format);
    }
    System.out.println("start");
    //
    //        thread = new Thread(new Runnable() {
    //            @Override
    //            public void run() {
    //                try {
    //
    //                } catch (Exception e) {
    //                    throw new RuntimeException("failed",e);
    //                }
    //            }
    //        });
    //        thread.start();
    tableEnvironment
        .executeSql("insert into YASHANDB_INTEGER_TYPES_TABLE select * from INTEGER_TYPES_TABLE")
        .print();
    env.execute("Oracle to YashanDB Sync Job");
    Thread.sleep(Long.parseLong("3000"));
    ResultSet resultSet =
        yashandbStatement.executeQuery("select count(*) from INTEGER_TYPES_TABLE");
    if (resultSet.next()) {
      String string = resultSet.getString(1);
      System.out.println(string);
    } else {
      System.out.println("fali=null");
    }
    thread.interrupt();
    System.out.println("end");
  }

  @After
  public void after() throws SQLException, IOException {
    prePrepare(oracleStatement, clearOracleSql);
    prePrepare(yashandbStatement, clearYashandbSql);
    oracleStatement.close();
    yashandbStatement.close();
    yashandbConn.close();
    oracleConn.close();
  }
}
