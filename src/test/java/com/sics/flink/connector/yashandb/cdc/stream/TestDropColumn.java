package com.sics.flink.connector.yashandb.cdc.stream;

import com.sics.flink.connector.yashandb.cdc.sql.CdcTestBase;
import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.JsonYstreamDeserializationSchema;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test drop column dml. */
public class TestDropColumn extends CdcTestBase {

  private static final TableId SOURCE_TAB =
      new TableId(Configuration.yashandbUsername, "STREAM_TAB2");
  private static final String serverName = "test-stream-latest-2";
  private static final String INSERT_DATA_SQL =
      String.format("INSERT INTO %s values(?,?,?,?,?)", SOURCE_TAB.getTable());

  private static final String INSERT_DATA_SQL2 =
      String.format("INSERT INTO %s values(?,?,?,?)", SOURCE_TAB.getTable());
  private static final String CREATE_SOURCE_SQL =
      String.format(
          "create table %s(ID INT primary key,ID01 CHAR(20),ID02 VARCHAR(20),ID03 NCHAR(20),ID04 NVARCHAR(20))",
          SOURCE_TAB.getTable());
  private static final String ALTER_TABLE_SQL =
      String.format(
          "ALTER TABLE %s ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", SOURCE_TAB.getTable());

  private static final String DROP_COLUMN_SQL =
      String.format("ALTER TABLE %s DROP COLUMN ID01", SOURCE_TAB.getTable());

  private static final int COLUMN_COUNT = 5;

  @BeforeEach
  public void setUp() throws SQLException {
    init();
    super.close(SOURCE_TAB, null, serverName);
    try {
      this.statement.execute(CREATE_SOURCE_SQL);
    } catch (SQLException e) {
      this.statement.execute(String.format("drop table %s", SOURCE_TAB.getTable()));
      this.statement.execute(CREATE_SOURCE_SQL);
    }

    statement.execute(ALTER_TABLE_SQL);
  }

  private static final ArrayBlockingQueue<String> cacheData = new ArrayBlockingQueue<>(128);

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

          try {
            env.fromSource(source, WatermarkStrategy.noWatermarks(), "yashandb source")
                .flatMap(
                    new FlatMapFunction<String, Object>() {
                      private static final long serialVersionUID = 1L;

                      @Override
                      public void flatMap(String s, Collector<Object> collector) throws Exception {
                        if (s.contains(SOURCE_TAB.getTable())) {
                          cacheData.add(s);
                        }
                        collector.collect(s);
                      }
                    })
                .setParallelism(1)
                .print()
                .setParallelism(1);
            env.execute("Print yashadnb Snapshot + RedoLog");
          } catch (Exception e) {
            throwable = e;
          }
          System.out.println("end stream");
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
    PreparedStatement preparedStatement = connection.prepareStatement(INSERT_DATA_SQL);
    for (int i = 1; i < 2; i++) {
      for (int j = 0; j < COLUMN_COUNT; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();

    connection.createStatement().execute(DROP_COLUMN_SQL);
    preparedStatement = connection.prepareStatement(INSERT_DATA_SQL2);
    for (int i = 11; i < 13; i++) {
      for (int j = 0; j < COLUMN_COUNT - 1; j++) {
        preparedStatement.setString(j + 1, String.valueOf(i));
      }
      preparedStatement.addBatch();
    }
    preparedStatement.executeBatch();

    // count 20 time
    int time = 0;
    while (yashanDBCdcThread.isAlive() && throwable == null && cacheData.size() < 5 && time < 20) {
      Thread.sleep(3000L);
      System.out.println("sleep 3s");
      time++;
    }
    List<String> list = cacheData.stream().collect(Collectors.toList());
    Assertions.assertTrue(list.get(2).contains(DROP_COLUMN_SQL));
    Assertions.assertNull(throwable);
  }

  @AfterEach
  public void tearDown() throws SQLException {
    super.close(SOURCE_TAB, null, serverName);
  }
}
