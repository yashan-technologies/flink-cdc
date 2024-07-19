package com.sics.flink.connector.yashandb;

import java.util.Properties;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.jdbc.JdbcIncrementalSource;
import org.apache.flink.cdc.connectors.oracle.source.OracleSourceBuilder;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class TestOracleToKafka {
  public static void main(String[] args) throws Exception {
    KafkaSink<String> sink =
        KafkaSink.<String>builder()
            .setBootstrapServers("192.168.8.203:9092")
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setTopic("testoracle")
                    .setValueSerializationSchema(new SimpleStringSchema())
                    .build())
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build();

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    Properties debeziumProperties = new Properties();
    debeziumProperties.setProperty("log.mining.strategy", "online_catalog");
    JdbcIncrementalSource<String> oracleChangeEventSource =
        new OracleSourceBuilder()
            .hostname("192.168.8.203")
            .port(1523)
            .databaseList("EE.oracle.docker")
            .schemaList("FLINKUSER")
            .tableList("FLINKUSER.TEST3")
            .username("FLINKUSER")
            .password("flinkpw")
            .deserializer(new JsonDebeziumDeserializationSchema())
            .includeSchemaChanges(true) // output the schema changes as well
            .startupOptions(StartupOptions.latest())
            .debeziumProperties(debeziumProperties)
            .splitSize(2)
            .build();
    DataStreamSource<String> stringDataStreamSource =
        env.fromSource(
            oracleChangeEventSource, WatermarkStrategy.noWatermarks(), "OracleParallelSource");
    //        stringDataStreamSource.print();\
    stringDataStreamSource.sinkTo(sink);
    env.execute();
  }
}
