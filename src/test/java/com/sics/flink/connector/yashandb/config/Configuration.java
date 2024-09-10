package com.sics.flink.connector.yashandb.config;

import java.util.ResourceBundle;

public class Configuration {
  public static final String yashandbUrl;
  public static final String yashandbUsername;
  public static final String yashandbPassword;
  public static final String yashandbHostname;
  public static final String yashandbPort;

  public static final String yashandbYacUrl;
  public static final String yashandbYacUsername;
  public static final String yashandbYacPassword;
  public static final String yashandbYacHostname;
  public static final String yashandbYacPort;

  public static final String oracleHostName;
  public static final String oracleUserName;
  public static final String oraclePort;
  public static final String oraclePassword;
  public static final String oracleDbName;
  public static final String oracleDbNamePdb;
  public static final long threadSleep;

  public static final String oracleUrl;
  public static final String oraclePdbUrl;
  public static final String oracle11Url;

  public static final boolean enableDebug;

  public static final String oracle11HostName;
  public static final String oracle11UserName;
  public static final String oracle11Port;
  public static final String oracle11Password;
  public static final String oracle11DbName;

  public static final boolean skipOracleTest;

  static {
    ResourceBundle application = ResourceBundle.getBundle("application");
    yashandbUsername = application.getString("yashandb.username");
    yashandbPassword = application.getString("yashandb.password");
    yashandbUrl = application.getString("yashandb.url");
    yashandbHostname = application.getString("yashandb.hostname");
    yashandbPort = application.getString("yashandb.port");

    yashandbYacUsername = application.getString("yashandb.yac.username");
    yashandbYacPassword = application.getString("yashandb.yac.password");
    yashandbYacUrl = application.getString("yashandb.yac.url");
    yashandbYacHostname = application.getString("yashandb.yac.hostname");
    yashandbYacPort = application.getString("yashandb.yac.port");

    oracleHostName = application.getString("oracle.hostname");
    oraclePort = application.getString("oracle.port");
    oracleUserName = application.getString("oracle.username");
    oraclePassword = application.getString("oracle.password");
    oracleDbName = application.getString("oracle.database-name");
    oracleDbNamePdb = application.getString("oracle.database-name-pdb");
    oracleUrl =
        String.format("jdbc:oracle:thin:@%s:%s/%s", oracleHostName, oraclePort, oracleDbName);
    oraclePdbUrl =
        String.format("jdbc:oracle:thin:@%s:%s/%s", oracleHostName, oraclePort, oracleDbNamePdb);

    threadSleep = Long.parseLong(application.getString("thread.sleep"));
    enableDebug = Boolean.parseBoolean(application.getString("enable.debug"));

    oracle11HostName = application.getString("oracle11.hostname");
    oracle11Port = application.getString("oracle11.port");
    oracle11UserName = application.getString("oracle11.username");
    oracle11Password = application.getString("oracle11.password");
    oracle11DbName = application.getString("oracle11.database-name");
    oracle11Url =
        String.format("jdbc:oracle:thin:@%s:%s/%s", oracle11HostName, oracle11Port, oracle11DbName);
    skipOracleTest = Boolean.parseBoolean(application.getString("skip.oracle.test"));
  }
}
