package com.sics.flink.connector.yashandb.cdc.y2yac;

import static com.sics.flink.connector.yashandb.demo.ClearAllYstreamServer.YSTREAM_DROP_SERVER_FORMAT;
import static com.sics.flink.connector.yashandb.demo.ClearAllYstreamServer.YSTREAM_STOP_SERVER_FORMAT;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Assertions;

public abstract class CdcTestBase {
  protected volatile Throwable throwable;
  protected Connection sourceConnection;
  protected Statement sourceStatement;

  protected Connection targetConnection;
  protected Statement targetStatement;
  protected int LOOP_TIME = 10;

  protected void init() throws SQLException {
    sourceConnection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword);
    sourceStatement = sourceConnection.createStatement();

    targetConnection =
        DriverManager.getConnection(
            Configuration.yashandbYacUrl,
            Configuration.yashandbYacUsername,
            Configuration.yashandbYacPassword);
    targetStatement = targetConnection.createStatement();
  }

  protected Thread createYashanDBCdcThread(String sourceSql, String targetSql, String insertSql) {
    return new Thread(
        () -> {
          StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
          org.apache.flink.configuration.Configuration configuration =
              new org.apache.flink.configuration.Configuration();
          configuration.setString("execution.runtime-mode", "streaming");
          EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
          env.enableCheckpointing(3000);
          StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);

          tableEnvironment.executeSql(sourceSql);
          tableEnvironment.executeSql(targetSql);
          tableEnvironment.executeSql(insertSql).print();
          try {
            env.execute();
          } catch (Exception e) {
            throwable = e;
          }
        });
  }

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
        + "\t'scan.startup.mode'='initial',\n"
        + "\t'table-name'='"
        + tableId.getTable()
        + "');\n";
  }

  protected String createYashandbTargetSql(String createTable, TableId tableId) {
    return createTable
        + "with(\n"
        + "\t'connector' = 'yashandb',\n"
        + "\t'url'='"
        + Configuration.yashandbYacUrl
        + "',\n"
        + "\t'hostname'='"
        + Configuration.yashandbYacHostname
        + "',\n"
        + "\t'port'='"
        + Configuration.yashandbYacPort
        + "',\n"
        + "\t'username'='"
        + Configuration.yashandbYacUsername
        + "',\n"
        + "\t'password'='"
        + Configuration.yashandbYacPassword
        + "',\n"
        + "\t'schema-name'='"
        + tableId.getSchema()
        + "',\n"
        + "\t'table-name'='"
        + tableId.getTable()
        + "');\n";
  }

  protected void waitDataSync(TableId targetTable, int dataCount, Thread yashanDBCdcThread)
      throws Throwable {
    for (int i = 0; i < LOOP_TIME; i++) {
      if (throwable != null) {
        throw throwable;
      }
      System.out.println(i);
      Thread.sleep(3000L);
      try (ResultSet resultSet =
          targetStatement.executeQuery("select count(*) from " + targetTable.getTable())) {
        while (resultSet.next()) {
          int size = resultSet.getInt(1);
          if (size >= dataCount) {
            yashanDBCdcThread.interrupt();
            return;
          }
        }
      }
    }
    if (throwable != null) {
      throw throwable;
    }
    yashanDBCdcThread.interrupt();
  }

  protected void assertData(
      String selectTargetSql,
      int columnCount,
      Set<String> data,
      Set<String> targetData,
      Thread yashanDBCdcThread)
      throws Throwable {
    for (int i = 0; i < LOOP_TIME; i++) {
      if (throwable != null) {
        throw throwable;
      }
      System.out.println(i);
      Thread.sleep(3000L);
      data.clear();
      try (ResultSet resultSet = targetStatement.executeQuery(selectTargetSql)) {
        while (resultSet.next()) {
          StringBuilder builder = new StringBuilder();
          for (int j = 0; j < columnCount; j++) {
            builder.append("'").append(resultSet.getString(j + 1)).append("'").append(",");
          }
          data.add(builder.toString());
        }
      }
      if (data.size() >= targetData.size()) {
        break;
      }
    }
    if (throwable != null) {
      throw throwable;
    }
    yashanDBCdcThread.interrupt();
    data.forEach(System.out::println);
    Assertions.assertEquals(targetData.size(), data.size());
    for (String str : data) {
      Assertions.assertTrue(targetData.contains(str), "not contain data:" + str);
    }
  }

  protected void close(TableId sourceTab, TableId targetTab, String serverName)
      throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      String stopSql = String.format(YSTREAM_STOP_SERVER_FORMAT, serverName);
      statement.execute(stopSql);
      String dropSql = String.format(YSTREAM_DROP_SERVER_FORMAT, serverName);
      statement.execute(dropSql);
      //      try {
      //          statement.execute("drop table " + sourceTab.getTable());
      //      } catch (SQLException e) {
      //      }
      //
      //      try {
      //          statement.execute("drop table " + targetTab.getTable());
      //      } catch (SQLException e) {
      //      }
    }
  }
}
