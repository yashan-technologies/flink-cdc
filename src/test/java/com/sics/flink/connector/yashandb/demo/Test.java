package com.sics.flink.connector.yashandb.demo;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public class Test {
  private static volatile boolean interrupted = false;
  private static final String url = "jdbc:yasdb://192.168.8.203:2688/1";
  private static final String username = "SYS";
  private static final String password = "Cod-2022";
  private static final String server = "server1112";

  public static void main(String[] args) throws SQLException {
    try (Connection connection = DriverManager.getConnection(url, username, password)) {
      connection.setAutoCommit(false);
      PreparedStatement preparedStatement =
          connection.prepareStatement("insert into TEST1.TAB2 values (?,?)");
      int num = 0;
      for (int i = 10000000; i < 20000000; i++) {
        preparedStatement.setString(1, String.valueOf(i + 1));
        preparedStatement.setString(2, String.valueOf(i + 2));
        preparedStatement.addBatch();
        if (i % 100000 == 0) {
          System.out.println("已插入：" + i);
        }
        num++;
        if (num == 100000) {
          System.out.println("开始executeBatch");
          preparedStatement.executeBatch();
          System.out.println("开始commit");
          connection.commit();
          num = 0;
        }
      }
      System.out.println("开始executeBatch");
      preparedStatement.executeBatch();
      System.out.println("开始commit");
      connection.commit();
    }
  }
}
