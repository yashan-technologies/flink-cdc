package com.sics.flink.connector.yashandb;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.ystream.YstreamClientBoot;
import com.sics.ystream.conf.StartMode;
import com.sics.ystream.conf.YstreamConfig;
import com.sics.ystream.deserializer.DefaultDeserializer;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.YstreamDdl;
import com.sics.ystream.result.YstreamLcrInterface;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

public class TestYstreamRecover {
  private static volatile boolean interrupted = false;
  private static final String url = "jdbc:yasdb://192.168.8.203:2688/1";
  private static final String username = "SYS";
  private static final String password = "Cod-2022";
  private static final String server = "server2";

  public static void main(String[] args) throws SQLException {
    try (Connection connection = DriverManager.getConnection(url, username, password);
        Statement statement = connection.createStatement()) {
      // 创建YStream Server
      statement.execute(
          String.format(
              "EXEC DBMS_YSTREAM_ADM.CREATE('%s', '%s', null)",
              server, Configuration.yashandbUsername));
      // 指定表名
      statement.execute(
          "EXEC DBMS_YSTREAM_ADM.ADD_TABLES('" + server + "', '\"TEST1\".\"TAB1\"', null)");
      // 启动YStream Server。
      statement.execute("EXEC DBMS_YSTREAM_ADM.START('" + server + "')");
    }
    try (YstreamClientBoot<YstreamLcrInterface> boot = YstreamClientBoot.getClient()) {
      Position position = new Position();
      boot.open(
          YstreamConfig.<YstreamLcrInterface>builder()
              .setHost("192.168.8.203")
              .setPort("2688")
              .setUser(username)
              .setPassword(password)
              .setDeserializer(new DefaultDeserializer())
              .setServerName(server)
              .setStartMode(StartMode.RECOVER)
              .setRecoverPosition(position)
              .build());
      while (!interrupted) {
        YstreamLcrInterface next = boot.next();
        boot.setAppliedPosition(position);
        System.out.println(next);
        LcrType lcrType = next.getLcrType();
        switch (lcrType) {
          case YSTREAM_DDL:
            YstreamDdl next1 = (YstreamDdl) next;
            position = next1.getPosition();
        }
      }
    } catch (YstreamException e) {
      throw new RuntimeException(e);
    } catch (InterruptedException ignore) {
      Thread.currentThread().interrupt();
    }
  }
}
