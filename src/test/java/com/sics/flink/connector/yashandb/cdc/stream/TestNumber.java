package com.sics.flink.connector.yashandb.cdc.stream;

import com.sics.flink.connector.yashandb.JdbcConnectionOptions;
import com.sics.flink.connector.yashandb.JdbcExecutionOptions;
import com.sics.flink.connector.yashandb.JdbcSink;
import com.sics.flink.connector.yashandb.cdc.sql.CdcTestBase;
import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.JsonYstreamDeserializationSchema;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 测试yashandb-cdc数值类型：TINYINT，SMALLINT，INT，BIGINT，FLOAT，DOUBLE，NUMBER，BIT */
public class TestNumber extends CdcTestBase {
  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "STREAM_TAB");
  private static final TableId TARGET_TAB =
      new TableId(Configuration.yashandbUsername, "STREAM_TAB_SINK");
  private static final String serverName = "test-stream-latest";
  private static final String INSERT_DATA_SQL =
      "INSERT INTO " + SOURCE_TAB.getTable() + " values(?,?,?,?,?)";
  private static final String CREATE_SOURCE_SQL =
      "create table "
          + SOURCE_TAB.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";
  private static final String ALTER_TABLE_SQL =
      "ALTER TABLE " + SOURCE_TAB.getTable() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
  private static final String CREATE_TARGET_SQL =
      "create table "
          + TARGET_TAB.getTable()
          + "(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),"
          + "ID03 NCHAR(20),ID04 NVARCHAR(20))";

  private static final int COLUMN_COUNT = 5;

  private static final String SELECT_TARGET_SQL =
      "SELECT * from " + TARGET_TAB.getSchema() + "." + TARGET_TAB.getTable();

  @BeforeEach
  public void setUp() throws SQLException {
    init();
    try {
      this.statement.execute(CREATE_SOURCE_SQL);
    } catch (SQLException e) {
      this.statement.execute("drop table " + SOURCE_TAB.getTable());
      this.statement.execute(CREATE_SOURCE_SQL);
    }

    statement.execute(ALTER_TABLE_SQL);

    try {
      statement.execute(CREATE_TARGET_SQL);
    } catch (SQLException e) {
      this.statement.execute("drop table " + TARGET_TAB.getTable());
      statement.execute(CREATE_TARGET_SQL);
    }
  }

  protected Thread createYashanDBCdcThread() {
    return new Thread(
        () -> {
          YashanDBIncrementalSource<String> source =
              YashanDBIncrementalSource.<String>newBuilder()
                  .hostname(Configuration.yashandbHostname)
                  .port(Integer.parseInt(Configuration.yashandbPort))
                  .fetchSize(1024)
                  .schemaList(Configuration.yashandbUsername)
                  .startupOptions(StartupOptions.latest())
                  .deserializer(new JsonYstreamDeserializationSchema())
                  .username(Configuration.yashandbUsername)
                  .password(Configuration.yashandbPassword)
                  .tableList(SOURCE_TAB.getSchema() + "." + SOURCE_TAB.getTable())
                  .ystreamOptions(YstreamOptions.defaultOption)
                  .ystreamServerName(serverName)
                  .build();
          StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

          DataStreamSource<String> yashandbSource =
              env.fromSource(source, WatermarkStrategy.noWatermarks(), "yashandb source")
                  .setParallelism(4);
          SingleOutputStreamOperator<Data> streamOperator =
              yashandbSource.flatMap(
                  new FlatMapFunction<String, Data>() {
                    private final ObjectMapper mapper = new ObjectMapper();

                    @Override
                    public void flatMap(String value, Collector<Data> out) throws Exception {

                      JsonNode jsonNode = mapper.readTree(value);
                      if (jsonNode.get("op").asText().equals("DML_I")) {
                        int data1 = jsonNode.get("changeEvent").get("newValues").get(0).asInt();
                        String data2 = jsonNode.get("changeEvent").get("newValues").get(1).asText();
                        String data3 = jsonNode.get("changeEvent").get("newValues").get(2).asText();
                        String data4 = jsonNode.get("changeEvent").get("newValues").get(3).asText();
                        String data5 = jsonNode.get("changeEvent").get("newValues").get(4).asText();
                        Object[] objects = new Object[5];
                        objects[0] = data1;
                        objects[1] = data2;
                        objects[2] = data3;
                        objects[3] = data4;
                        objects[4] = data5;
                        out.collect(new Data(objects, null));
                      }
                    }
                  });
          streamOperator.addSink(
              JdbcSink.sink(
                  "insert into " + TARGET_TAB.getTable() + " values (?,?,?,?,?)",
                  (ps, t) -> {
                    ps.setObject(1, t.newValues[0]);
                    ps.setObject(2, t.newValues[1]);
                    ps.setObject(3, t.newValues[2]);
                    ps.setObject(4, t.newValues[3]);
                    ps.setObject(5, t.newValues[4]);
                  },
                  JdbcExecutionOptions.builder().withBatchIntervalMs(3000).build(),
                  new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                      .withUrl(Configuration.yashandbUrl)
                      .withUsername(Configuration.yashandbUsername)
                      .withPassword(Configuration.yashandbPassword)
                      .build()));
          try {
            env.execute("Print yashadnb Snapshot + RedoLog");
          } catch (Exception e) {
            throwable = e;
          }
        });
  }

  public static class Data {
    public Object[] newValues;
    public Object[] oldValues;

    public Data(Object[] newValues, Object[] oldValues) {
      this.newValues = newValues;
      this.oldValues = oldValues;
    }
  }

  @Test
  void test() throws Throwable {
    Thread yashanDBCdcThread = createYashanDBCdcThread();
    yashanDBCdcThread.start();
    Thread.sleep(10000L);
    Set<String> data = new HashSet<>();
    PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 1; i < 10; i++) {
      for (int j = 0; j < COLUMN_COUNT; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();
    int sum;
    for (int i = 0; i < 10; i++) {
      Thread.sleep(2000L);
      ResultSet resultSet = statement.executeQuery("select count(*) from " + TARGET_TAB.getTable());
      if (resultSet.next()) {
        sum = resultSet.getInt(1);
        if (sum >= 9) {
          break;
        }
      }
    }
    assertData();
  }

  protected void assertData() throws Throwable {
    if (throwable != null) {
      throw throwable;
    }
    Set<String> sourceDataMap = new HashSet<>();
    try (ResultSet resultSet = statement.executeQuery("select * from " + SOURCE_TAB.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < COLUMN_COUNT; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sourceDataMap.add(builder.toString());
      }
    }
    int sum = 0;
    try (ResultSet resultSet = statement.executeQuery("select * from " + TARGET_TAB.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < COLUMN_COUNT; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sum++;
        Assertions.assertTrue(
            sourceDataMap.contains(builder.toString()), "not contain key :" + builder.toString());
      }
    }
    Assertions.assertEquals(sourceDataMap.size(), sum);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, TARGET_TAB, serverName);
  }
}
