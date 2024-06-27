package com.sics.flink.connector.yashandb.config;

import java.util.ResourceBundle;

public class Configuration {
  public static final String yashandbUrl;
  public static final String yashandbUsername;
  public static final String yashandbPassword;

  public static final String oracleHostName;
  public static final String oracleUserName;
  public static final String oraclePort;
  public static final String oraclePassword;
  public static final String oracleDbName;
  public static final long threadSleep;

  public static final String oracleUrl;

  static {
    ResourceBundle application = ResourceBundle.getBundle("application");
    yashandbUsername = application.getString("yashandb.username");
    yashandbPassword = application.getString("yashandb.password");
    yashandbUrl = application.getString("yashandb.url");
    oracleHostName = application.getString("oracle.hostname");
    oraclePort = application.getString("oracle.port");
    oracleUserName = application.getString("oracle.username");
    oraclePassword = application.getString("oracle.password");
    oracleDbName = application.getString("oracle.database-name");
    oracleUrl =
        String.format("jdbc:oracle:thin:@%s:%s/%s", oracleHostName, oraclePort, oracleDbName);

    threadSleep = Long.parseLong(application.getString("thread.sleep"));
  }
}
