package com.sics.flink.connector.yashandb;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.platform.commons.util.StringUtils;

public class BaseTest {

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

  public void post(Statement statement, String fileName) throws IOException, SQLException {
    List<String> list = readSQLStatements(fileName);
    for (String s : list) {
      statement.execute(s);
    }
  }
}
