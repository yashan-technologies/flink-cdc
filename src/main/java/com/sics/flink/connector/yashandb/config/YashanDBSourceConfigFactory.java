package com.sics.flink.connector.yashandb.config;

import com.sics.flink.connector.yashandb.constant.Constant;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.table.JdbcConnectorOptions;
import java.io.Serializable;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

public class YashanDBSourceConfigFactory implements Serializable {
  private static final long serialVersionUID = 1L;

  protected int port;
  protected String hostname;
  protected String username;
  protected String password;
  protected List<String> databaseList;
  protected List<String> schemaList;
  protected List<String> tableList;
  protected StartupOptions startupOptions = StartupOptions.initial();
  protected boolean includeSchemaChanges = false;
  protected boolean closeIdleReaders = false;
  protected double distributionFactorUpper =
      JdbcConnectorOptions.SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND.defaultValue();
  protected double distributionFactorLower =
      JdbcConnectorOptions.SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND.defaultValue();
  protected int splitSize =
      JdbcConnectorOptions.SCAN_INCREMENTAL_SNAPSHOT_CHUNK_SIZE.defaultValue();
  protected int splitMetaGroupSize = JdbcConnectorOptions.CHUNK_META_GROUP_SIZE.defaultValue();
  protected int fetchSize = JdbcConnectorOptions.SCAN_SNAPSHOT_FETCH_SIZE.defaultValue();
  protected String serverTimeZone = JdbcConnectorOptions.SERVER_TIME_ZONE.defaultValue();
  protected Duration connectTimeout = JdbcConnectorOptions.CONNECT_TIMEOUT.defaultValue();
  protected int connectMaxRetries = JdbcConnectorOptions.CONNECT_MAX_RETRIES.defaultValue();
  protected int ystreamConnectMaxRetries =
      JdbcConnectorOptions.YSTREAM_CONNECT_MAX_RETRIES.defaultValue();
  protected int connectionPoolSize = JdbcConnectorOptions.CONNECTION_POOL_SIZE.defaultValue();
  protected int maxQueueSize = JdbcConnectorOptions.MAX_QUEUE_SIZE.defaultValue();
  protected YstreamOptions ystreamOptions = YstreamOptions.defaultOption;
  protected String ystreamServerName;
  protected boolean ystreamManualServer = true;
  protected String chunkKeyColumn;
  protected boolean skipSnapshotBackfill =
      JdbcConnectorOptions.SCAN_INCREMENTAL_SNAPSHOT_BACKFILL_SKIP.defaultValue();
  protected boolean scanNewlyAddedTableEnabled =
      JdbcConnectorOptions.SCAN_NEWLY_ADDED_TABLE_ENABLED.defaultValue();

  @Nullable private String url;

  /** Integer port number of the database server. */
  public YashanDBSourceConfigFactory hostname(String hostname) {
    this.hostname = hostname;
    return this;
  }

  /** Integer port number of the database server. */
  public YashanDBSourceConfigFactory port(int port) {
    this.port = port;
    return this;
  }

  /** Url to use when connecting to the Oracle database server. */
  public YashanDBSourceConfigFactory url(@Nullable String url) {
    this.url = url;
    return this;
  }

  /**
   * An optional list of regular expressions that match database names to be monitored; any database
   * name not included in the whitelist will be excluded from monitoring. By default all databases
   * will be monitored.
   */
  public YashanDBSourceConfigFactory databaseList(String... databaseList) {
    this.databaseList = Arrays.asList(databaseList);
    return this;
  }

  public YashanDBSourceConfigFactory schemaList(String... schemaList) {
    this.schemaList = Arrays.asList(schemaList);
    return this;
  }

  /**
   * An optional list of regular expressions that match fully-qualified table identifiers for tables
   * to be monitored; any table not included in the list will be excluded from monitoring. Each
   * identifier is of t、he form databaseName.tableName. By default the connector will monitor every
   * non-system table in each monitored database.
   */
  public YashanDBSourceConfigFactory tableList(String... tableList) {
    this.tableList = Arrays.asList(tableList);
    return this;
  }

  /** Name of the user to use when connecting to the database server. */
  public YashanDBSourceConfigFactory username(String username) {
    this.username = username;
    return this;
  }

  /** Password to use when connecting to the database server. */
  public YashanDBSourceConfigFactory password(String password) {
    this.password = password;
    return this;
  }

  /**
   * The split size (number of rows) of table snapshot, captured tables are split into multiple
   * splits when read the snapshot of table.
   */
  public YashanDBSourceConfigFactory splitSize(int splitSize) {
    this.splitSize = splitSize;
    return this;
  }

  /**
   * The group size of split meta, if the meta size exceeds the group size, the meta will be divided
   * into multiple groups.
   */
  public YashanDBSourceConfigFactory splitMetaGroupSize(int splitMetaGroupSize) {
    this.splitMetaGroupSize = splitMetaGroupSize;
    return this;
  }

  /**
   * The upper bound of split key evenly distribution factor, the factor is used to determine
   * whether the table is evenly distribution or not.
   */
  public YashanDBSourceConfigFactory distributionFactorUpper(double distributionFactorUpper) {
    this.distributionFactorUpper = distributionFactorUpper;
    return this;
  }

  /**
   * The lower bound of split key evenly distribution factor, the factor is used to determine
   * whether the table is evenly distribution or not.
   */
  public YashanDBSourceConfigFactory distributionFactorLower(double distributionFactorLower) {
    this.distributionFactorLower = distributionFactorLower;
    return this;
  }

  /** The maximum fetch size for per poll when read table snapshot. */
  public YashanDBSourceConfigFactory fetchSize(int fetchSize) {
    this.fetchSize = fetchSize;
    return this;
  }

  /**
   * The maximum time that the connector should wait after trying to connect to the database server
   * before timing out.
   */
  public YashanDBSourceConfigFactory connectTimeout(Duration connectTimeout) {
    this.connectTimeout = connectTimeout;
    return this;
  }

  /** The connection pool size. */
  public YashanDBSourceConfigFactory connectionPoolSize(int connectionPoolSize) {
    this.connectionPoolSize = connectionPoolSize;
    return this;
  }

  /** The max retry times to get connection. */
  public YashanDBSourceConfigFactory connectMaxRetries(int connectMaxRetries) {
    this.connectMaxRetries = connectMaxRetries;
    return this;
  }

  /** The max retry times for ystream connection. */
  public YashanDBSourceConfigFactory ystreamConnectMaxRetries(int ystreamConnectMaxRetries) {
    this.ystreamConnectMaxRetries = ystreamConnectMaxRetries;
    return this;
  }

  /** The fetch task max queue size. */
  public YashanDBSourceConfigFactory maxQueueSize(int maxQueueSize) {
    this.maxQueueSize = maxQueueSize;
    return this;
  }

  /** The ystream options. */
  public YashanDBSourceConfigFactory ystreamOptions(YstreamOptions ystreamOptions) {
    this.ystreamOptions = ystreamOptions;
    return this;
  }

  public YashanDBSourceConfigFactory ystreamServerName(String ystreamServerName) {
    this.ystreamServerName = ystreamServerName;
    return this;
  }

  public YashanDBSourceConfigFactory ystreamManualServer(boolean ystreamManualServer) {
    this.ystreamManualServer = ystreamManualServer;
    return this;
  }

  /** Whether the {@link YashanDBSourceConfig} should output the schema changes or not. */
  public YashanDBSourceConfigFactory includeSchemaChanges(boolean includeSchemaChanges) {
    this.includeSchemaChanges = includeSchemaChanges;
    return this;
  }

  /**
   * The chunk key of table snapshot, captured tables are split into multiple chunks by the chunk
   * key column when read the snapshot of table.
   */
  public YashanDBSourceConfigFactory chunkKeyColumn(String chunkKeyColumn) {
    this.chunkKeyColumn = chunkKeyColumn;
    return this;
  }

  /** Specifies the startup options. */
  public YashanDBSourceConfigFactory startupOptions(StartupOptions startupOptions) {
    switch (startupOptions.startupMode) {
      case INITIAL:
      case SNAPSHOT:
      case LATEST_OFFSET:
        break;
      default:
        throw new UnsupportedOperationException(
            "Unsupported startup mode: " + startupOptions.startupMode);
    }
    this.startupOptions = startupOptions;
    return this;
  }

  /**
   * Whether to close idle readers at the end of the snapshot phase. This feature depends on
   * FLIP-147: Support Checkpoints After Tasks Finished. The flink version is required to be greater
   * than or equal to 1.14, and the configuration <code>
   * 'execution.checkpointing.checkpoints-after-tasks-finish.enabled'</code> needs to be set to
   * true.
   *
   * <p>See more
   * https://cwiki.apache.org/confluence/display/FLINK/FLIP-147%3A+Support+Checkpoints+After+Tasks+Finished.
   */
  public YashanDBSourceConfigFactory closeIdleReaders(boolean closeIdleReaders) {
    this.closeIdleReaders = closeIdleReaders;
    return this;
  }

  /**
   * Whether to skip backfill in snapshot reading phase.
   *
   * <p>If backfill is skipped, changes on captured tables during snapshot phase will be consumed
   * later in stream reading phase instead of being merged into the snapshot.
   *
   * <p>WARNING: Skipping backfill might lead to data inconsistency because some change log events
   * happened within the snapshot phase might be replayed (only at-least-once semantic is promised).
   * For example updating an already updated value in snapshot, or deleting an already deleted entry
   * in snapshot. These replayed change log events should be handled specially.
   */
  public YashanDBSourceConfigFactory skipSnapshotBackfill(boolean skipSnapshotBackfill) {
    this.skipSnapshotBackfill = skipSnapshotBackfill;
    return this;
  }

  /** Whether this should scan the newly added tables or not. */
  public YashanDBSourceConfigFactory scanNewlyAddedTableEnabled(
      boolean scanNewlyAddedTableEnabled) {
    this.scanNewlyAddedTableEnabled = scanNewlyAddedTableEnabled;
    return this;
  }

  /** Creates a new {@link YashanDBSourceConfig} for the given subtask {@code subtaskId}. */
  public YashanDBSourceConfig create(int subtaskId) {
    // Add ystream option in the future

    return new YashanDBSourceConfig(
        Constant.YASHANDB_DRIVER_CLASS,
        hostname,
        port,
        username,
        password,
        databaseList,
        schemaList,
        tableList,
        fetchSize,
        serverTimeZone,
        connectTimeout,
        connectMaxRetries,
        ystreamConnectMaxRetries,
        connectionPoolSize,
        chunkKeyColumn,
        startupOptions,
        splitSize,
        splitMetaGroupSize,
        distributionFactorUpper,
        distributionFactorLower,
        includeSchemaChanges,
        closeIdleReaders,
        skipSnapshotBackfill,
        scanNewlyAddedTableEnabled,
        maxQueueSize,
        ystreamServerName,
        ystreamManualServer,
        ystreamOptions);
  }
}
