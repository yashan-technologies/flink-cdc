package com.sics.flink.connector.yashandb.config;

import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import javax.annotation.Nullable;

public class YashanDBSourceConfig implements Serializable {
  private static final long serialVersionUID = 1121212L;

  protected final String driverClassName;
  protected final String hostname;
  protected final int port;
  protected final String username;
  protected final String password;
  protected final List<String> databaseList;
  protected final List<String> schemaList;
  protected final List<String> tableList;
  protected final int fetchSize;
  protected final String serverTimeZone;
  protected final Duration connectTimeout;
  protected final int connectMaxRetries;
  protected final int ystreamConnectMaxRetries;
  protected final int connectionPoolSize;
  protected final String chunkKeyColumn;

  protected final StartupOptions startupOptions;
  protected final int splitSize;
  protected final int splitMetaGroupSize;
  protected final double distributionFactorUpper;
  protected final double distributionFactorLower;
  protected final boolean includeSchemaChanges;
  protected final boolean closeIdleReaders;
  protected final boolean skipSnapshotBackfill;
  protected final boolean isScanNewlyAddedTableEnabled;
  protected final int maxQueueSize;

  private String url;
  private final YstreamOptions ystreamOptions;
  private final String ystreamServerName;
  private final boolean ystreamManualServer;

  public YashanDBSourceConfig(
      String driverClassName,
      String hostname,
      int port,
      String username,
      String password,
      List<String> databaseList,
      List<String> schemaList,
      List<String> tableList,
      int fetchSize,
      String serverTimeZone,
      Duration connectTimeout,
      int connectMaxRetries,
      int ystreamConnectMaxRetries,
      int connectionPoolSize,
      String chunkKeyColumn,
      StartupOptions startupOptions,
      int splitSize,
      int splitMetaGroupSize,
      double distributionFactorUpper,
      double distributionFactorLower,
      boolean includeSchemaChanges,
      boolean closeIdleReaders,
      boolean skipSnapshotBackfill,
      boolean isScanNewlyAddedTableEnabled,
      int maxQueueSize,
      String ystreamServerName,
      boolean ystreamManualServer,
      YstreamOptions ystreamOptions) {
    this.driverClassName = driverClassName;
    this.hostname = hostname;
    this.port = port;
    this.username = username;
    this.password = password;
    this.databaseList = databaseList;
    this.schemaList = schemaList;
    this.tableList = tableList;
    this.fetchSize = fetchSize;
    this.maxQueueSize = maxQueueSize;
    this.ystreamServerName = ystreamServerName;
    this.ystreamManualServer = ystreamManualServer;
    this.ystreamOptions = ystreamOptions;
    this.url = String.format("jdbc:yasdb://%s:%s/test", hostname, port);
    this.serverTimeZone = serverTimeZone;
    this.connectTimeout = connectTimeout;
    this.connectMaxRetries = connectMaxRetries;
    this.ystreamConnectMaxRetries = ystreamConnectMaxRetries;
    this.connectionPoolSize = connectionPoolSize;
    this.chunkKeyColumn = chunkKeyColumn;
    this.startupOptions = startupOptions;
    this.splitSize = splitSize;
    this.splitMetaGroupSize = splitMetaGroupSize;
    this.distributionFactorUpper = distributionFactorUpper;
    this.distributionFactorLower = distributionFactorLower;
    this.includeSchemaChanges = includeSchemaChanges;
    this.closeIdleReaders = closeIdleReaders;
    this.skipSnapshotBackfill = skipSnapshotBackfill;
    this.isScanNewlyAddedTableEnabled = isScanNewlyAddedTableEnabled;
  }

  public String getDriverClassName() {
    return driverClassName;
  }

  public String getHostname() {
    return hostname;
  }

  public int getPort() {
    return port;
  }

  public String getUsername() {
    return username;
  }

  public String getPassword() {
    return password;
  }

  public List<String> getDatabaseList() {
    return databaseList;
  }

  public List<String> getSchemaList() {
    return schemaList;
  }

  public List<String> getTableList() {
    return tableList;
  }

  public int getFetchSize() {
    return fetchSize;
  }

  public String getServerTimeZone() {
    return serverTimeZone;
  }

  public Duration getConnectTimeout() {
    return connectTimeout;
  }

  public int getConnectMaxRetries() {
    return connectMaxRetries;
  }

  public int getYstreamConnectMaxRetries() {
    return ystreamConnectMaxRetries;
  }

  public int getConnectionPoolSize() {
    return connectionPoolSize;
  }

  public String getChunkKeyColumn() {
    return chunkKeyColumn;
  }

  public StartupOptions getStartupOptions() {
    return startupOptions;
  }

  public int getSplitSize() {
    return splitSize;
  }

  public int getSplitMetaGroupSize() {
    return splitMetaGroupSize;
  }

  public double getDistributionFactorUpper() {
    return distributionFactorUpper;
  }

  public double getDistributionFactorLower() {
    return distributionFactorLower;
  }

  public boolean isIncludeSchemaChanges() {
    return includeSchemaChanges;
  }

  public boolean isCloseIdleReaders() {
    return closeIdleReaders;
  }

  public boolean isSkipSnapshotBackfill() {
    return skipSnapshotBackfill;
  }

  public boolean isScanNewlyAddedTableEnabled() {
    return isScanNewlyAddedTableEnabled;
  }

  public int getMaxQueueSize() {
    return maxQueueSize;
  }

  public YstreamOptions getYstreamOptions() {
    return ystreamOptions;
  }

  public String getYstreamServerName() {
    return ystreamServerName;
  }

  public boolean isYstreamManualServer() {
    return ystreamManualServer;
  }

  public String getUrl() {
    return url;
  }

  public void setUrl(@Nullable String url) {
    this.url = url;
  }
}
