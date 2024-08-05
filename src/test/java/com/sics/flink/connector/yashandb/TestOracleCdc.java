package com.sics.flink.connector.yashandb;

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
    debeziumProperties.setProperty("lob.enabled", "true");
    //    debeziumProperties.setProperty("database.pdb.name","PDB");

    //    JdbcIncrementalSource<String> oracleChangeEventSource =
    //        new OracleSourceBuilder()
    //            .hostname("192.168.7.151")
    //            .port(1522)
    //            .databaseList("PDB")
    ////            .schemaList("C##FLINKUSER")
    //            .tableList("C##FLINKUSER.TEST7")
    //            .username("C##FLINKUSER")
    //            .password("flinkpw")
    //                .url("jdbc:oracle:thin:@//192.168.7.151:1522/PDB")
    //            .deserializer(new JsonDebeziumDeserializationSchema())
    ////            .includeSchemaChanges(true) // output the schema changes as well
    //            .startupOptions(StartupOptions.latest())
    //            .debeziumProperties(debeziumProperties)
    //            .splitSize(2)
    //            .build();
    JdbcIncrementalSource<String> oracleChangeEventSource =
        new OracleSourceBuilder()
            .hostname("192.168.8.203")
            .port(1621)
            .databaseList("EE.oracle.docker")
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
