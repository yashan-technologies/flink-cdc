package com.sics.flink.connector.yashandb;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public class TestYstream {
  private static volatile boolean interrupted = false;
  private static final String url = "jdbc:yasdb://192.168.8.203:2688/1";
  private static final String username = "SYS";
  private static final String password = "Cod-2022";
  private static final String server = "server1112";

  public static void main(String[] args) throws SQLException {
    try (Connection connection = DriverManager.getConnection(url, username, password)) {
      connection.setAutoCommit(false);
      PreparedStatement preparedStatement =
          connection.prepareStatement("insert into TEST1.TAB3 values (?,?)");
      preparedStatement.setString(1, String.valueOf(1));
      preparedStatement.setString(2, String.valueOf(2));
      preparedStatement.addBatch();
      preparedStatement.executeBatch();
      while (true) {
        System.out.println("sa");
        Thread.sleep(22002);
      }

      // 创建YStream Server
      //      statement.execute(
      //          String.format(
      //              "EXEC DBMS_YSTREAM_ADM.CREATE('%s', '%s', null)",
      //              server, Configuration.yashandbUsername));
      //      // 指定表名
      //      statement.execute(
      //          "EXEC DBMS_YSTREAM_ADM.ADD_TABLES('" + server + "', '\"TEST1\".\"TAB1\"', null)");
      //      // 启动YStream Server。
      //      statement.execute("EXEC DBMS_YSTREAM_ADM.START('" + server + "')");
    } catch (InterruptedException e) {
      e.printStackTrace();
    }
    //    try (YstreamClientBoot<String> boot = YstreamClientBoot.getClient()) {
    //
    //      boot.open(
    //          YstreamConfig.<String>builder()
    //              .setHost("192.168.8.203")
    //              .setPort("2688")
    //              .setUser(username)
    //              .setPassword(password)
    //              .setDeserializer(new StringDeserializer())
    //              .setServerName(server)
    //              .build());
    //      while (!interrupted) {
    //        String next = boot.next();
    //        System.out.println(next);
    //      }
    //    } catch (YstreamException e) {
    //      throw new RuntimeException(e);
    //    } catch (InterruptedException ignore) {
    //      Thread.currentThread().interrupt();
    //    }
  }
}
