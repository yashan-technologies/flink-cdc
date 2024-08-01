package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.YstreamDeserializationSchema;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import java.time.Duration;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;

@Internal
public class YashanDBSourceBuilder<T> {
  private final YashanDBSourceConfigFactory configFactory = new YashanDBSourceConfigFactory();

  private YashandbDialect dialect;
  private YstreamDeserializationSchema<T> deserializer;

  public YashanDBSourceBuilder<T> hostname(String hostname) {
    this.configFactory.hostname(hostname);
    return this;
  }

  /** Url to use when connecting to the Oracle database server. */
  public YashanDBSourceBuilder<T> url(@Nullable String url) {
    this.configFactory.url(url);
    return this;
  }

  /** Integer port number of the Oracle database server. */
  public YashanDBSourceBuilder<T> port(int port) {
    this.configFactory.port(port);
    return this;
  }

  /**
   * An required list of regular expressions that match database names to be monitored; any database
   * name not included in the whitelist will be excluded from monitoring.
   */
  public YashanDBSourceBuilder<T> databaseList(String... databaseList) {
    this.configFactory.databaseList(databaseList);
    return this;
  }

  /**
   * An optional list of regular expressions that match schema names to be monitored; any schema
   * name not included in the whitelist will be excluded from monitoring. By default all non-system
   * schemas will be monitored.
   */
  public YashanDBSourceBuilder<T> schemaList(String... schemaList) {
    this.configFactory.schemaList(schemaList);
    return this;
  }

  /**
   * An required list of regular expressions that match fully-qualified table identifiers for tables
   * to be monitored; any table not included in the list will be excluded from monitoring. Each
   * identifier is of the form {@code <databaseName>.<tableName>}.
   */
  public YashanDBSourceBuilder<T> tableList(String... tableList) {
    this.configFactory.tableList(tableList);
    return this;
  }

  /** Name of the Oracle database to use when connecting to the Oracle database server. */
  public YashanDBSourceBuilder<T> username(String username) {
    this.configFactory.username(username);
    return this;
  }

  /** Password to use when connecting to the Oracle database server. */
  public YashanDBSourceBuilder<T> password(String password) {
    this.configFactory.password(password);
    return this;
  }

  /**
   * The session time zone in database server, e.g. "America/Los_Angeles". It controls how the
   * TIMESTAMP type in Oracle converted to STRING. See more
   * https://debezium.io/documentation/reference/1.9/connectors/oracle.html#oracle-temporal-types
   */
  public YashanDBSourceBuilder<T> serverTimeZone(String timeZone) {
    this.configFactory.serverTimeZone(timeZone);
    return this;
  }

  /**
   * The split size (number of rows) of table snapshot, captured tables are split into multiple
   * splits when read the snapshot of table.
   */
  public YashanDBSourceBuilder<T> splitSize(int splitSize) {
    this.configFactory.splitSize(splitSize);
    return this;
  }

  /**
   * The group size of split meta, if the meta size exceeds the group size, the meta will be will be
   * divided into multiple groups.
   */
  public YashanDBSourceBuilder<T> splitMetaGroupSize(int splitMetaGroupSize) {
    this.configFactory.splitMetaGroupSize(splitMetaGroupSize);
    return this;
  }

  /**
   * The upper bound of split key evenly distribution factor, the factor is used to determine
   * whether the table is evenly distribution or not.
   */
  public YashanDBSourceBuilder<T> distributionFactorUpper(double distributionFactorUpper) {
    this.configFactory.distributionFactorUpper(distributionFactorUpper);
    return this;
  }

  /**
   * The lower bound of split key evenly distribution factor, the factor is used to determine
   * whether the table is evenly distribution or not.
   */
  public YashanDBSourceBuilder<T> distributionFactorLower(double distributionFactorLower) {
    this.configFactory.distributionFactorLower(distributionFactorLower);
    return this;
  }

  /** The maximum fetch size for per poll when read table snapshot. */
  public YashanDBSourceBuilder<T> fetchSize(int fetchSize) {
    this.configFactory.fetchSize(fetchSize);
    return this;
  }

  /**
   * The maximum time that the connector should wait after trying to connect to the Oracle database
   * server before timing out.
   */
  public YashanDBSourceBuilder<T> connectTimeout(Duration connectTimeout) {
    this.configFactory.connectTimeout(connectTimeout);
    return this;
  }

  /** The max retry times to get connection. */
  public YashanDBSourceBuilder<T> connectMaxRetries(int connectMaxRetries) {
    this.configFactory.connectMaxRetries(connectMaxRetries);
    return this;
  }

  public YashanDBSourceBuilder<T> maxQueueSize(int maxQueueSize) {
    this.configFactory.maxQueueSize(maxQueueSize);
    return this;
  }

  public YashanDBSourceBuilder<T> ystreamServerName(String ystreamServerName) {
    this.configFactory.ystreamServerName(ystreamServerName);
    return this;
  }

  public YashanDBSourceBuilder<T> ystreamOptions(YstreamOptions ystreamOptions) {
    this.configFactory.ystreamOptions(ystreamOptions);
    return this;
  }

  /** The connection pool size. */
  public YashanDBSourceBuilder<T> connectionPoolSize(int connectionPoolSize) {
    this.configFactory.connectionPoolSize(connectionPoolSize);
    return this;
  }

  /** Whether the {@link YashanDBIncrementalSource} should output the schema changes or not. */
  public YashanDBSourceBuilder<T> includeSchemaChanges(boolean includeSchemaChanges) {
    this.configFactory.includeSchemaChanges(includeSchemaChanges);
    return this;
  }

  /** Specifies the startup options. */
  public YashanDBSourceBuilder<T> startupOptions(StartupOptions startupOptions) {
    this.configFactory.startupOptions(startupOptions);
    return this;
  }

  /**
   * The chunk key of table snapshot, captured tables are split into multiple chunks by the chunk
   * key column when read the snapshot of table.
   */
  public YashanDBSourceBuilder<T> chunkKeyColumn(String chunkKeyColumn) {
    this.configFactory.chunkKeyColumn(chunkKeyColumn);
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
  public YashanDBSourceBuilder<T> closeIdleReaders(boolean closeIdleReaders) {
    this.configFactory.closeIdleReaders(closeIdleReaders);
    return this;
  }

  /** The deserializer used to convert from consumed {@link SourceRecord}. */
  public YashanDBSourceBuilder<T> deserializer(YstreamDeserializationSchema<T> deserializer) {
    this.deserializer = deserializer;
    return this;
  }

  /**
   * Whether to skip backfill in snapshot reading phase.
   *
   * <p>If backfill is skipped, changes on captured tables during snapshot phase will be consumed
   * later in binlog reading phase instead of being merged into the snapshot.
   *
   * <p>WARNING: Skipping backfill might lead to data inconsistency because some binlog events
   * happened within the snapshot phase might be replayed (only at-least-once semantic is promised).
   * For example updating an already updated value in snapshot, or deleting an already deleted entry
   * in snapshot. These replayed binlog events should be handled specially.
   */
  public YashanDBSourceBuilder<T> skipSnapshotBackfill(boolean skipSnapshotBackfill) {
    this.configFactory.skipSnapshotBackfill(skipSnapshotBackfill);
    return this;
  }

  /**
   * Build the {@link YashanDBIncrementalSource}.
   *
   * @return a OracleParallelSource with the settings made for this builder.
   */
  public YashanDBIncrementalSource<T> build() {
    this.dialect = new YashandbDialect();
    return new YashanDBIncrementalSource<T>(configFactory, dialect, deserializer);
  }

  public static <T> YashanDBSourceBuilder<T> newBuilder() {
    return new YashanDBSourceBuilder<>();
  }
}
