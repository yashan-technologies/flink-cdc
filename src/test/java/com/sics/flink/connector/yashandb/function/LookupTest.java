package com.sics.flink.connector.yashandb.function;

import com.sics.flink.connector.yashandb.config.Configuration;
import java.sql.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class LookupTest {
  @BeforeAll
  public static void setUp() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      statement.execute("drop table if exists tab_lookup_02 ");
      statement.execute("create table tab_lookup_02(id int,str varchar(32)) ");

      statement.execute("drop table if exists tab_lookup_01 ");
      statement.execute("create table tab_lookup_01(id int primary key,str varchar(32)) ");
      statement.execute("insert into tab_lookup_01 values (1,'aaa'),(2,'aaa'),(3,'aaa')");
      statement.execute("insert into tab_lookup_02 values (1,'a'),(3,'aaa'),(4,'aaa')");
    }
  }

  @Test
  void test() throws SQLException {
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
            + "     'hostname' = '"
            + Configuration.yashandbHostname
            + "',\n"
            + "     'port' = '"
            + Configuration.yashandbPort
            + "',\n"
            + "     'url' = '"
            + Configuration.yashandbUrl
            + "',\n"
            + "     'username' = '"
            + Configuration.yashandbUsername
            + "',\n"
            + "     'password' = '"
            + Configuration.yashandbPassword
            + "',\n"
            + "     'schema-name' = '"
            + Configuration.yashandbUsername
            + "',\n"
            + "     'table-name' = 'TAB_LOOKUP_01');");

    tableEnvironment.executeSql(
        "CREATE TABLE SOURCE_TAB02 (\n"
            + "     ID INT NOT NULL,\n"
            + "     STR STRING\n"
            + "     ) WITH (\n"
            + "     'connector' = 'yashandb',\n"
            + "     'hostname' = '"
            + Configuration.yashandbHostname
            + "',\n"
            + "     'port' = '"
            + Configuration.yashandbPort
            + "',\n"
            + "     'url' = '"
            + Configuration.yashandbUrl
            + "',\n"
            + "     'username' = '"
            + Configuration.yashandbUsername
            + "',\n"
            + "     'password' = '"
            + Configuration.yashandbPassword
            + "',\n"
            + "     'schema-name' = '"
            + Configuration.yashandbUsername
            + "',\n"
            + "   'lookup.cache.max-rows' = '10000',\n"
            + "    'lookup.cache.ttl' = '30min\n',"
            + "    'lookup.max-retries' = '2',\n"
            + "    'lookup.cache.max-rows' = '100000',\n"
            + "     'table-name' = 'TAB_LOOKUP_02');");

    CloseableIterator<Row> result =
        tableEnvironment
            .executeSql(
                "select o.*,c.STR,'cccc' as name from  SOURCE_TAB01 as o join  SOURCE_TAB02"
                    + " for SYSTEM_TIME AS OF o.proc_time AS c on o.ID=c.ID")
            .collect();
    int count = 0;
    while (result.hasNext()) {
      count++;
      Row row = result.next();

      Assertions.assertEquals(row.getFieldNames(true).size(), 5);
      Assertions.assertEquals(row.getField(4), "cccc");
    }
    Assertions.assertEquals(2, count);

    result =
        tableEnvironment
            .executeSql(
                "select o.*,c.STR from  SOURCE_TAB01 as o join  SOURCE_TAB02"
                    + " for SYSTEM_TIME AS OF o.proc_time AS c on o.ID=c.ID and o.STR = c.STR")
            .collect();
    count = 0;
    while (result.hasNext()) {
      count++;
      Row row = result.next();

      Assertions.assertEquals(3, row.getField(0));
      Assertions.assertEquals(row.getFieldNames(true).size(), 4);
      Assertions.assertEquals(row.getField(1), "aaa");
    }
    Assertions.assertEquals(1, count);

    result =
        tableEnvironment
            .executeSql(
                "select o.*,c.STR from  SOURCE_TAB01 as o  left join  SOURCE_TAB02"
                    + " for SYSTEM_TIME AS OF o.proc_time AS c on o.ID=c.ID")
            .collect();
    count = 0;
    while (result.hasNext()) {
      Row row = result.next();

      Assertions.assertEquals(++count, row.getField(0));
      Assertions.assertEquals(row.getField(1), "aaa");
    }
  }
}
