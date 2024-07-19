package com.sics.flink.connector.yashandb.utils;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;

public class YashanDBUtils {

  private static final YashandbDialect dialect = new YashandbDialect();

  public static String displayCurrentScn(YashanDBSourceConfig sourceConfig) throws FlinkException {
    try (Connection connection = createConnecion(sourceConfig)) {
      return currentRedoLogScn(connection);
    } catch (Exception e) {
      throw new FlinkException("Read the redoLog offset error", e);
    }
  }
  /** Fetch current redoLog offsets in Oracle Server. */
  public static String currentRedoLogScn(Connection connection) {
    try {
      ResultSet resultSet = connection.createStatement().executeQuery(dialect.getCurrentScn());
      if (resultSet.next()) {
        return resultSet.getString(1);
      } else {
        throw new FlinkRuntimeException(
            "Cannot read the scn via '"
                + dialect.getCurrentScn()
                + "'. Make sure your server is correctly configured");
      }
    } catch (SQLException e) {
      throw new FlinkRuntimeException(
          "Cannot read the redo log position via '"
              + dialect.getCurrentScn()
              + "'. Make sure your server is correctly configured",
          e);
    }
  }

  public static Connection createConnecion(YashanDBSourceConfig sourceConfig) throws SQLException {
    return DriverManager.getConnection(
        sourceConfig.getUrl(), sourceConfig.getUsername(), sourceConfig.getPassword());
  }
}
