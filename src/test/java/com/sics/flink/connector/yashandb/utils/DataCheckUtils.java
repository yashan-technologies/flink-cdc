package com.sics.flink.connector.yashandb.utils;

import com.sics.flink.connector.yashandb.metadata.TableId;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Assertions;

public class DataCheckUtils {
  public static void assertData(
      Throwable throwable,
      TableId sourceTable,
      TableId targetTable,
      int columnCount,
      Statement statement)
      throws Throwable {
    if (throwable != null) {
      throw throwable;
    }
    Set<String> sourceDataMap = new HashSet<>();
    try (ResultSet resultSet = statement.executeQuery("select * from " + sourceTable.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < columnCount; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sourceDataMap.add(builder.toString());
      }
    }
    int sum = 0;
    try (ResultSet resultSet = statement.executeQuery("select * from " + targetTable.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < columnCount; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sum++;
        Assertions.assertTrue(
            sourceDataMap.contains(builder.toString()),
            "target data :\"" + builder + "\" not in source");
      }
    }
    Assertions.assertEquals(sourceDataMap.size(), sum);
  }

  public static void assertData(
      Throwable throwable,
      TableId sourceTable,
      TableId targetTable,
      int columnCount,
      Statement sourceStmt,
      Statement targetStmt)
      throws Throwable {
    if (throwable != null) {
      throw throwable;
    }
    Set<String> sourceDataMap = new HashSet<>();
    try (ResultSet resultSet = sourceStmt.executeQuery("select * from " + sourceTable.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < columnCount; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sourceDataMap.add(builder.toString());
      }
    }
    int sum = 0;
    try (ResultSet resultSet = targetStmt.executeQuery("select * from " + targetTable.getTable())) {
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < columnCount; i++) {
          String string = resultSet.getString(i + 1);
          builder.append(string).append(",");
        }
        sum++;
        Assertions.assertTrue(
            sourceDataMap.contains(builder.toString()),
            "target data :\"" + builder + "\" not in source");
      }
    }
    Assertions.assertEquals(sourceDataMap.size(), sum);
  }
}
