package com.sics.flink.connector.yashandb.demo;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

public class ClearAllYstreamServer {
  private static final String url = "jdbc:yasdb://192.168.8.203:2688/test";
  private static final String username = "SYS";
  private static final String password = "Cod-2022";
  public static final String YSTREAM_STOP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.STOP('%s')";
  public static final String YSTREAM_DROP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.DROP('%s')";

  public static void main(String[] args) throws SQLException {
    List<String> all = new ArrayList<>();
    try (Connection connection = DriverManager.getConnection(url, username, password); ) {
      Statement statement = connection.createStatement();
      ResultSet resultSet =
          statement.executeQuery("SELECT SERVER_NAME  FROM SYS.\"V_$YSTREAM_SERVER\" vys ");
      while (resultSet.next()) {
        all.add(resultSet.getString(1));
      }
      for (String server : all) {
        try {
          String stopSql = String.format(YSTREAM_STOP_SERVER_FORMAT, server);
          statement.execute(stopSql);
        } catch (SQLException e) {

        }
        String dropSql = String.format(YSTREAM_DROP_SERVER_FORMAT, server);
        statement.execute(dropSql);
      }
    }
  }
}
