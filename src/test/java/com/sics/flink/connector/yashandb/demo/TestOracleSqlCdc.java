package com.sics.flink.connector.yashandb.demo;

import com.sics.flink.connector.yashandb.config.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class TestOracleSqlCdc {
  public static void main(String[] args) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    org.apache.flink.configuration.Configuration configuration =
        new org.apache.flink.configuration.Configuration();
    configuration.setString("execution.runtime-mode", "streaming");
    EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
    tableEnvironment.executeSql(
        "      create table O_TEST5(\n"
            + "\tID01 DECIMAL ,\n"
            + "\tID02 STRING, PRIMARY KEY(ID01) NOT ENFORCED\n"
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
            + "\t'table-name'='TEST6'\n"
            + "  );\n"
            + "  ");

    tableEnvironment.executeSql(
        "      create table Y_TEST5(\n"
            + "\tID01 DECIMAL ,\n"
            + "\tID02 STRING, PRIMARY KEY(ID01) NOT ENFORCED\n"
            + ")with(\n"
            + "\t'connector' = 'yashandb',\n"
            + "\t'url'='"
            + Configuration.yashandbUrl
            + "',\n"
            + "\t'username'='"
            + Configuration.yashandbUsername
            + "',\n"
            + "\t'password'='"
            + Configuration.yashandbPassword
            + "',\n"
            + "\t'schema-name'='"
            + Configuration.yashandbUsername
            + "',\n"
            + "\t'table-name'='TEST6'\n"
            + "  );\n"
            + "  ");
    tableEnvironment.executeSql("insert into Y_TEST5 select * from O_TEST5");

    try {
      env.execute();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
