package com.sics.flink.connector.yashandb.demo;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class TestYashanDBSqlCdc {
  public static void main(String[] args) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    org.apache.flink.configuration.Configuration configuration =
        new org.apache.flink.configuration.Configuration();
    configuration.setString("execution.runtime-mode", "streaming");
    EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
    //    tableEnvironment.executeSql(
    //        "CREATE TABLE TARGET_TAB01 (\n"
    //            + "     ID INT NOT NULL,\n"
    //            + "     STR STRING,\n"
    //            + "     PRIMARY KEY(ID) NOT ENFORCED\n"
    //            + "     ) WITH (\n"
    //            + "     'connector' = 'yashandb',\n"
    //            + "\t  'url' = 'jdbc:yasdb://192.168.8.205:1688/SYS',\n"
    //            + "     'hostname' = '192.168.8.205',\n"
    //            + "     'port' = '1688',\n"
    //            + "     'username' = 'TEST2',\n"
    //            + "     'password' = '123456',\n"
    //            + "     'schema-name' = 'TEST2',\n"
    //            + "     'table-name' = 'TAB01');\n");
    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB01 (\n"
            + "     ID DECIMAL NOT NULL,\n"
            + "     COLUMN1 STRING,\n"
            + "     PRIMARY KEY(ID) NOT ENFORCED\n"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb-cdc',\n"
            + "     'hostname' = '172.16.90.71',\n"
            + "     'port' = '7688',\n"
            //            + "     'username' = 'SYS',\n"
            + "     'username' = 'SYS',\n"
            + "     'password' = 'Cod-2022',\n"
            + "     'ystream.serverName'='cdc',\n"
            + "     'schema-name' = 'TEST',\n"
            + "     'table-name' = 'TAB')");
    //    tableEnvironment.executeSql(
    //        "      create table Y_TEST6(\n"
    //            + "\tID DECIMAL ,\n"
    //            + "\tSTR STRING"
    //            + ")with(\n"
    //            + "\t'connector' = 'yashandb',\n"
    //            + "\t'url'='jdbc:yasdb://192.168.8.203:2688/test',\n"
    //            + "\t'hostname'='192.168.8.203',\n"
    //            + "\t'port'='2688',\n"
    //            + "\t'username'='SYS',\n"
    //            + "\t'password'='Cod-2022',\n"
    //            + "\t'schema-name'='TEST1',\n"
    //            + "\t'table-name'='TAB3'\n"
    //            + "  );\n"
    //            + "  ");
    tableEnvironment.executeSql("select * from SOURCE_TAB01 ").print();
    //    tableEnvironment.executeSql("select * from Y_TEST5 ").print();
    try {
      env.execute();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
