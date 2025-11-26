package com.sics.flink.connector.yashandb.yashandb;

import com.sics.flink.connector.yashandb.JdbcConnectionOptions;
import com.sics.flink.connector.yashandb.JdbcExecutionOptions;
import com.sics.flink.connector.yashandb.JdbcSink;
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.JsonYstreamDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.Test;

public class StreamApiTest {

    public static void main(String[] args) throws Exception {
        testSource();
        testSink();
    }

    private static void testSource() throws Exception {
        YashanDBIncrementalSource<String> source =
                YashanDBIncrementalSource.<String>newBuilder()
                        .hostname("127.0.0.1")
                        .port(11688)
                        .fetchSize(1024)
                        .schemaList("CDC")
                        .startupOptions(StartupOptions.initial())
                        .deserializer(new JsonYstreamDeserializationSchema())
                        .username("CDC")
                        .password("YashanDB@123")
                        .tableList("CDC.TEST")
                        .ystreamOptions(YstreamOptions.defaultOption) // ystream option
                        .ystreamServerName("cdc")
                        .build();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "YashanDB Source")
                .setParallelism(4)
                .print()
                .setParallelism(1);
        env.execute("Print yashadnb Snapshot + RedoLog");
    }

    private static void testSink() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.fromElements(new Row(5, "5"))
                .addSink(
                        JdbcSink.sink(
                                "insert into test (id,column1) values (?, ?)",
                                (statement, book) -> {
                                    statement.setDouble(1, 7);
                                    statement.setString(2, "7");
                                },
                                JdbcExecutionOptions.builder()
                                        .withBatchSize(1000)
                                        .withBatchIntervalMs(200)
                                        .withMaxRetries(5)
                                        .build(),
                                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                        .withUrl("jdbc:yasdb://127.0.0.1:11688/")
                                        .withDriverName("com.yashandb.jdbc.YasDriver")
                                        .withUsername("CDC")
                                        .withPassword("YashanDB@123")
                                        .build()));

        env.execute();
    }

    private static class Row {
        private final Integer id;
        private final String column1;

        public Row(Integer id, String column1) {
            this.id = id;
            this.column1 = column1;
        }

        public Integer getId() {
            return id;
        }

        public String getColumn1() {
            return column1;
        }
    }
}
