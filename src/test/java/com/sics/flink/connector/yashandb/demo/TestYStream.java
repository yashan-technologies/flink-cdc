package com.sics.flink.connector.yashandb.demo;

import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.source.cdc.record.YstreamRecord;
import com.sics.flink.connector.yashandb.source.cdc.ystream.YstreamDeserializer;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import com.sics.ystream.YstreamClientBoot;
import com.sics.ystream.conf.StartMode;
import com.sics.ystream.conf.YstreamConfig;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.result.LogPosition;
import com.sics.ystream.result.Position;
import com.sics.ystream.result.SystemChangeNumber;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import org.apache.flink.util.FlinkRuntimeException;

public class TestYStream {
  public static final String serverName = "yuyu22u";
  public static final String url = "jdbc:yasdb://192.168.8.205:1688/SYS";
  public static final String password = "123456";
  public static final String username = "TEST";
  public static final List<String> schemaList = Collections.singletonList("TEST");
  public static final List<String> tableList = Collections.singletonList("TEST.TAB01");

  public static void main(String[] args) throws SQLException {
    Connection connection = DriverManager.getConnection(url, username, password);
    long redoLogScn = YashanDBQueryUtils.currentRedoLogScn(connection);
    Position position;
    position = new Position(new SystemChangeNumber(redoLogScn + 1), new LogPosition());
    Statement statement = connection.createStatement();
    YashandbDialect dialect = new YashandbDialect();
    List<String> prepareSql =
        dialect.getYstreamPrepareSql(
            serverName, username, redoLogScn, schemaList, tableList, YstreamOptions.defaultOption);

    for (String sql : prepareSql) {
      try {
        statement.execute(sql);
      } catch (SQLException e) {
        throw new FlinkRuntimeException("初始化Ystream 服务失败, 执行SQL:" + sql, e);
      }
    }
    try (YstreamClientBoot<YstreamRecord> boot = YstreamClientBoot.getClient()) {
      boot.open(
          YstreamConfig.<YstreamRecord>builder()
              .setHost("192.168.8.205")
              .setPort("1688")
              .setUser(username)
              .setPassword(password)
              .setDeserializer(new YstreamDeserializer())
              .setRecoverPosition(position)
              .setStartMode(StartMode.RECOVER)
              .setServerName(serverName)
              .build());
      while (true) {
        YstreamRecord next = boot.next();
        if (next != null) {
          System.out.println(next);
        }
      }
    } catch (YstreamException e) {
      throw new RuntimeException("yastream client open error: " + e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
