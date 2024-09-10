package com.sics.flink.connector.yashandb.demo;

import com.sics.flink.connector.yashandb.config.Configuration;
import java.util.Properties;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.jdbc.JdbcIncrementalSource;
import org.apache.flink.cdc.connectors.oracle.source.OracleSourceBuilder;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class TestOracleCdc {
  public static void main(String[] args) throws Exception {
    Properties debeziumProperties = new Properties();
    debeziumProperties.setProperty("log.mining.strategy", "online_catalog");
    debeziumProperties.setProperty("log.mining.continuous.mine", "true");
    //    debeziumProperties.setProperty("lob.enabled", "true");
    JdbcIncrementalSource<String> oracleChangeEventSource =
        new OracleSourceBuilder()
            .hostname(Configuration.oracle11HostName)
            .port(Integer.parseInt(Configuration.oracle11Port))
            .databaseList(Configuration.oracle11DbName)
            //            .schemaList("C##FLINKUSER")
            .tableList("FLINKUSER.TEST6")
            .username("FLINKUSER")
            .password("flinkpw")
            //                    .url("jdbc:oracle:thin:@//192.168.7.151:1522/PDB")
            .deserializer(new JsonDebeziumDeserializationSchema())
            //            .includeSchemaChanges(true) // output the schema changes as well
            .startupOptions(StartupOptions.latest())
            .debeziumProperties(debeziumProperties)
            .splitSize(2)
            .build();

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // enable checkpoint
    env.enableCheckpointing(3000L);
    // set the source parallelism to 4
    env.fromSource(
            oracleChangeEventSource, WatermarkStrategy.noWatermarks(), "OracleParallelSource")
        .setParallelism(4)
        .print()
        .setParallelism(1);
    env.execute("Print Oracle Snapshot + RedoLog");
  }
}
