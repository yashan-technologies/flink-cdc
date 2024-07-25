package com.sics.flink.connector.yashandb.utils;

import static org.junit.jupiter.api.Assertions.*;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class YashanDBQueryUtilsTest {
  private Connection connection;
  private Statement statement;

  @BeforeEach
  void setUp() throws SQLException {
    connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword);
    statement = connection.createStatement();
  }

  @Test
  void queryTableSchema() throws SQLException {
    TableSchema tableSchema =
        YashanDBQueryUtils.queryTableSchema(connection, new TableId("\"TEST1\"", "TAB2"));
    System.out.println(tableSchema);
  }

  @Test
  void queryTablePrimary() {}

  @AfterEach
  void tearDown() throws SQLException {
    statement.close();
    connection.close();
  }
}
