package com.sics.flink.connector.yashandb;

import com.sics.flink.connector.yashandb.config.Configuration;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.After;
import org.junit.platform.commons.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class BaseTest {
  private static final Logger logger = LoggerFactory.getLogger(BaseTest.class);

  protected Connection sourceConn;
  protected Statement sourceStmt;
  protected Connection targetConn;
  protected Statement targetStmt;
  protected String path;

  protected String sourceSql;
  protected String clearSourceSql;
  protected String sourceFlinkSql;
  protected String targetSql;
  protected String clearTargetSql;
  protected String targetFlinkSql;
  protected String insertSql;
  protected Thread thread;
  protected Throwable throwable;

  protected void createThread() {
    thread =
        new Thread(
            () -> {
              StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
              org.apache.flink.configuration.Configuration configuration =
                  new org.apache.flink.configuration.Configuration();
              configuration.setString("execution.runtime-mode", "streaming");
              EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
              StreamTableEnvironment tableEnvironment =
                  StreamTableEnvironment.create(env, settings);
              List<String> flinkSql;
              try {
                flinkSql = readSQLStatements(sourceFlinkSql);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              for (String s : flinkSql) {
                tableEnvironment.executeSql(formatSourceFlinkSql(s));
              }

              List<String> yashandbFlinkSql1;
              try {
                yashandbFlinkSql1 = readSQLStatements(targetFlinkSql);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              for (String s : yashandbFlinkSql1) {
                tableEnvironment.executeSql(formatTargetFlinkSql(s));
              }
              if (Configuration.enableDebug) {
                tableEnvironment.executeSql(insertSql).print();
                try {
                  env.execute();
                } catch (Exception e) {
                  e.printStackTrace();
                }
              } else {
                tableEnvironment.executeSql(insertSql);
              }
            });
  }

  protected abstract String formatSourceFlinkSql(String sql);

  protected abstract String formatTargetFlinkSql(String sql);

  public void prePrepare(Statement statement, String fileName) throws IOException, SQLException {
    List<String> list = readSQLStatements(fileName);
    for (String s : list) {
      try {
        statement.execute(s);
      } catch (SQLException e) {
        throw new SQLException("execute sql:" + s, e);
      }
    }
  }

  public void clearDb(Statement statement, String fileName) throws IOException, SQLException {
    List<String> list = readSQLStatements(fileName);
    for (String s : list) {
      try {
        if (StringUtils.isNotBlank(s)) {
          statement.execute(s);
        }
      } catch (SQLException e) {
        logger.warn("not exist.", e);
      }
    }
  }

  public static List<String> readSQLStatements(String filePath) throws IOException {
    List<String> sqlStatements = new ArrayList<>();

    try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
      StringBuilder sb = new StringBuilder();
      String line;

      while ((line = reader.readLine()) != null) {
        sb.append(line.trim()); // 去除行首尾空格
        sb.append("\n"); // 添加空格，避免多行SQL语句连在一起

        if (line.endsWith(";")) { // 如果当前行以分号结尾，表示找到一个完整的SQL语句
          sqlStatements.add(sb.toString().replace(";", ""));
          sb = new StringBuilder(); // 重置StringBuilder准备下一个SQL语句
        }
      }

      // 如果文件末尾没有分号，但是sb中有内容，说明最后一个SQL语句没有分号
      if (StringUtils.isNotBlank(sb.toString())) {
        sqlStatements.add(sb.toString());
      }
    }
    return sqlStatements;
  }

  @After
  public void after() throws SQLException, IOException {
    if (Configuration.skipOracleTest) {
      return;
    }
    clearDb(sourceStmt, clearSourceSql);
    clearDb(targetStmt, clearTargetSql);
    if (thread != null) {
      thread.interrupt();
    }
    sourceStmt.close();
    targetStmt.close();
    sourceConn.close();
    targetConn.close();
  }
}
