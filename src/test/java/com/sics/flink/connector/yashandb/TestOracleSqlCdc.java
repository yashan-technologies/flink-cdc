package com.sics.flink.connector.yashandb;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class TestOracleSqlCdc {
  public static void main(String[] args) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    EnvironmentSettings settings = EnvironmentSettings.inStreamingMode().newInstance().build();
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
    tableEnvironment.executeSql(
        "      create table O_TEST5(\n"
            + "\tID DECIMAL ,\n"
            + "\tID02 STRING, PRIMARY KEY(ID) NOT ENFORCED\n"
            + ")with(\n"
            + "\t'connector' = 'oracle-cdc',\n"
            + "\t'hostname'='192.168.8.203',\n"
            + "\t'database-name'='EE.oracle.docker',\n"
            + "\t'port'='1523',\n"
            + "\t'username'='FLINKUSER',\n"
            + "\t'password'='flinkpw',\n"
            + "\t'schema-name'='FLINKUSER',\n"
            + "\t'scan.startup.mode'='initial',\n"
            + "\t'debezium.log.mining.continuous.mine'='true',\n"
            + "\t'debezium.log.mining.strategy'='online_catalog',\n"
            + "\t'table-name'='TEST5'\n"
            + "  );\n"
            + "  ");
    TableResult tableResult = tableEnvironment.executeSql("select * from O_TEST5");
    Table table = tableEnvironment.sqlQuery("select * from O_TEST5");

    try {
      env.execute();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
