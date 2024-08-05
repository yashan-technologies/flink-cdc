package com.sics.flink.connector.yashandb.cdc.task.initial.datatype;

import static com.sics.flink.connector.yashandb.ClearAllYstreamServer.YSTREAM_DROP_SERVER_FORMAT;
import static com.sics.flink.connector.yashandb.ClearAllYstreamServer.YSTREAM_STOP_SERVER_FORMAT;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.JsonYstreamDeserializationSchema;
import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** 测试yashandb-cdc数值类型：TINYINT，SMALLINT，INT，BIGINT，FLOAT，DOUBLE，NUMBER，BIT */
public class TestNumber {
  private static final TableId NUMBER_TAB =
      new TableId(Configuration.yashandbUsername, "NUMBER_TAB");
  private static final String serverName = "test-number5";
  private Throwable throwable;
  public static String outputPath =
      TestNumber.class.getClassLoader().getResource("").getPath() + "/sink/data/number";

  public static void deleteDirectory(String directoryPath) {
    File directory = new File(directoryPath);

    if (directory.exists()) {
      File[] files = directory.listFiles();
      if (files != null) {
        for (File file : files) {
          if (file.isDirectory()) {
            // 递归删除子文件夹
            deleteDirectory(file.getPath());
          } else {
            // 删除文件
            file.delete();
            System.out.println("Deleted file: " + file.getAbsolutePath());
          }
        }
      }
      // 删除空文件夹或目录
      directory.delete();
      System.out.println("Deleted directory: " + directory.getAbsolutePath());
    } else {
      System.out.println("Directory does not exist: " + directory.getAbsolutePath());
    }
  }

  @BeforeAll
  public static void setUp() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      statement.execute(
          "create table "
              + NUMBER_TAB.getTable()
              + "(ID INT primary key,ID01 TINYINT,ID02 SMALLINT,"
              + "ID03 BIGINT,ID04 FLOAT,ID05 DOUBLE,ID06 NUMBER, ID07 BIT(10))");
      PreparedStatement preparedStatement =
          connection.prepareStatement(
              "INSERT INTO " + NUMBER_TAB.getTable() + " values(?,?,?,?,?,?,?,?)");
      for (int i = 0; i < 10; i++) {
        for (int j = 0; j < 8; j++) {
          preparedStatement.setString(j + 1, String.valueOf(i));
        }
        preparedStatement.addBatch();
      }
      preparedStatement.executeBatch();
      connection.commit();
      statement.execute(
          "ALTER TABLE " + NUMBER_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
    }
    deleteDirectory(outputPath);
  }

  private Thread createYashanDBCdcThread() {
    return new Thread(
        () -> {
          YashanDBIncrementalSource<String> source =
              YashanDBIncrementalSource.<String>newBuilder()
                  .hostname(Configuration.yashandbHostname)
                  .port(Integer.parseInt(Configuration.yashandbPort))
                  .fetchSize(1024)
                  .schemaList(Configuration.yashandbUsername)
                  .startupOptions(StartupOptions.initial())
                  .deserializer(new JsonYstreamDeserializationSchema())
                  .username(Configuration.yashandbUsername)
                  .password(Configuration.yashandbPassword)
                  .tableList(NUMBER_TAB.getSchema() + "." + NUMBER_TAB.getTable())
                  .ystreamOptions(YstreamOptions.defaultOption)
                  .ystreamServerName(serverName)
                  .build();
          StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
          final FileSink<String> sink =
              FileSink.forRowFormat(new Path(outputPath), new SimpleStringEncoder<String>("UTF-8"))
                  .build();
          System.out.println("开始");
          env.fromSource(source, WatermarkStrategy.noWatermarks(), "yashandb source")
              .setParallelism(4)
              .sinkTo(sink);
          try {
            env.execute("Print yashadnb Snapshot + RedoLog");
          } catch (Exception e) {
            throwable = e;
          }
        });
  }

  @Test
  void testNumber() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    for (int i = 0; i < 10; i++) {
      if (throwable != null) {
        throw throwable;
      }
      System.out.println(i);
      Thread.sleep(3000L);
    }
    if (throwable != null) {
      throw throwable;
    }
  }

  @AfterAll
  public static void tearDown() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      ResultSet resultSet =
          statement.executeQuery("SELECT SERVER_NAME  FROM SYS.\"V_$YSTREAM_SERVER\" vys ");
      List<String> all = new ArrayList<>();
      while (resultSet.next()) {
        all.add(resultSet.getString(1));
      }
      for (String server : all) {
        String stopSql = String.format(YSTREAM_STOP_SERVER_FORMAT, server);
        statement.execute(stopSql);
        String dropSql = String.format(YSTREAM_DROP_SERVER_FORMAT, server);
        statement.execute(dropSql);
      }
      try {
        statement.execute("drop table " + NUMBER_TAB.getTable());
      } catch (SQLException e) {

      }
    }
  }
}
