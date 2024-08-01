package com.sics.flink.connector.yashandb;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class TestYashanDBSqlCdc {
  public static void main(String[] args) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    EnvironmentSettings settings = EnvironmentSettings.inStreamingMode().newInstance().build();
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);

    tableEnvironment.executeSql(
        "      create table Y_TEST5(\n"
            + "\tID DECIMAL ,\n"
            + "\tSTR STRING, PRIMARY KEY(ID) NOT ENFORCED\n"
            + ")with(\n"
            + "\t'connector' = 'yashandb-cdc',\n"
            + "\t'url'='jdbc:yasdb://192.168.8.203:2688/test',\n"
            + "\t'hostname'='192.168.8.203',\n"
            + "\t'port'='2688',\n"
            + "\t'username'='SYS',\n"
            + "\t'password'='Cod-2022',\n"
            + "\t'ystream.serverName'='weewewew',\n"
            + "\t'schema-name'='TEST1',\n"
            + "\t'scan.startup.mode'='initial',\n"
            + "\t'table-name'='TAB2'\n"
            + "  );\n"
            + "  ");
    tableEnvironment.executeSql(
        "      create table Y_TEST6(\n"
            + "\tID DECIMAL ,\n"
            + "\tSTR STRING"
            + ")with(\n"
            + "\t'connector' = 'yashandb',\n"
            + "\t'url'='jdbc:yasdb://192.168.8.203:2688/test',\n"
            + "\t'hostname'='192.168.8.203',\n"
            + "\t'port'='2688',\n"
            + "\t'username'='SYS',\n"
            + "\t'password'='Cod-2022',\n"
            + "\t'schema-name'='TEST1',\n"
            + "\t'table-name'='TAB3'\n"
            + "  );\n"
            + "  ");
    tableEnvironment.sqlQuery("select * from Y_TEST5 ").executeInsert("Y_TEST6").print();
    //    tableEnvironment.executeSql("select * from Y_TEST5 ").print();
    try {
      env.execute();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
