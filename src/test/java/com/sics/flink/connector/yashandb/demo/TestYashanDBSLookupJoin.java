package com.sics.flink.connector.yashandb.demo;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class TestYashanDBSLookupJoin {
  public static void main(String[] args) {

    test1(); // 处理时间

    test2(); // 事件时间
  }

  private static void test1() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    org.apache.flink.configuration.Configuration configuration =
        new org.apache.flink.configuration.Configuration();
    configuration.setString("execution.runtime-mode", "streaming");
    EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);

    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB01 (\n"
            + "     ID INT NOT NULL,\n"
            + "     STR STRING,\n"
            + "     PRIMARY KEY(ID) NOT ENFORCED,\n"
            + "     proc_time AS PROCTIME()\n"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb',\n"
            + "     'hostname' = '172.16.90.71',\n"
            + "     'port' = '2688',\n"
            + "     'url' = 'jdbc:yasdb://172.16.90.71:2688/test',\n"
            + "     'username' = 'SYS',\n"
            + "     'password' = 'Cod-2022',\n"
            + "     'schema-name' = 'SYS',\n"
            + "     'table-name' = 'TAB01');");

    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB02 (\n"
            + "     ID INT NOT NULL,\n"
            + "     STR STRING\n"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb',\n"
            + "     'hostname' = '172.16.90.71',\n"
            + "     'port' = '2688',\n"
            + "     'url' = 'jdbc:yasdb://172.16.90.71:2688/test',\n"
            + "     'username' = 'SYS',\n"
            + "     'password' = 'Cod-2022',\n"
            + "     'schema-name' = 'SYS',\n"
            + "   'lookup.cache.max-rows' = '10000',\n"
            + "    'lookup.cache.ttl' = '30min\n',"
            + "    'lookup.max-retries' = '2',\n"
            + "    'lookup.cache.max-rows' = '100000',\n"
            + "     'table-name' = 'TAB02');");

    tableEnvironment.executeSql("select * from SOURCE_TAB01 ").print();
    tableEnvironment.executeSql("select * from SOURCE_TAB02 ").print();
    tableEnvironment
        .executeSql(
            "select o.*,c.STR,'cccc' as name from  SOURCE_TAB01 as o join  SOURCE_TAB02"
                + " for SYSTEM_TIME AS OF o.proc_time AS c on o.ID=c.ID")
        .print();

    tableEnvironment
        .executeSql(
            "select o.*,c.STR,'cccc' as name from  SOURCE_TAB01 as o join  SOURCE_TAB02"
                + " for SYSTEM_TIME AS OF o.proc_time AS c on o.ID=c.ID and o.STR = c.STR")
        .print();
  }

  private static void test2() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    org.apache.flink.configuration.Configuration configuration =
        new org.apache.flink.configuration.Configuration();
    configuration.setString("execution.runtime-mode", "streaming");
    EnvironmentSettings settings = EnvironmentSettings.fromConfiguration(configuration);
    env.enableCheckpointing(3000);
    StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);

    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB03 (\n"
            + "     ID INT NOT NULL,\n"
            + "     STR STRING,\n"
            + "     PRIMARY KEY(ID) NOT ENFORCED,\n"
            + "     ORDER_TIME TIMESTAMP(3),  -- 事件时间字段\n"
            + "    WATERMARK FOR ORDER_TIME AS ORDER_TIME - INTERVAL '5' SECOND\n"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb',\n"
            + "     'hostname' = '172.16.90.71',\n"
            + "     'port' = '2688',\n"
            + "     'url' = 'jdbc:yasdb://172.16.90.71:2688/test',\n"
            + "     'username' = 'SYS',\n"
            + "     'password' = 'Cod-2022',\n"
            + "     'schema-name' = 'SYS',\n"
            + "     'table-name' = 'TEST3');");

    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB04 (\n"
            + "     CID INT NOT NULL,\n"
            + "     STR STRING,\n"
            + "valid_from TIMESTAMP(3),  -- 记录生效时间\n"
            + "    valid_to TIMESTAMP(3),\n"
            + " PRIMARY KEY (CID) NOT ENFORCED,\n"
            + "WATERMARK FOR valid_from AS valid_from - INTERVAL '0' SECOND"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb',\n"
            + "     'hostname' = '172.16.90.71',\n"
            + "     'port' = '2688',\n"
            + "     'url' = 'jdbc:yasdb://172.16.90.71:2688/test',\n"
            + "     'username' = 'SYS',\n"
            + "     'password' = 'Cod-2022',\n"
            + "     'schema-name' = 'SYS',\n"
            + "   'lookup.cache.max-rows' = '10000',\n"
            + "    'lookup.cache.ttl' = '30min\n',"
            + "    'lookup.max-retries' = '2',\n"
            + "    'lookup.cache.max-rows' = '100000',\n"
            + "     'table-name' = 'TEST4');");

    tableEnvironment.executeSql("select * from SOURCE_TAB03 ").print();
    tableEnvironment.executeSql("select * from SOURCE_TAB04 ").print();
    tableEnvironment
        .executeSql(
            "select o.*,c.STR,'cccc' as name from  SOURCE_TAB03 as o join  SOURCE_TAB04"
                + " for SYSTEM_TIME AS OF o.ORDER_TIME AS c on o.ID=c.CID WHERE o.ORDER_TIME BETWEEN c.valid_from AND c.valid_to")
        .print();
  }
}
