/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.sics.flink.connector.yashandb.table;

import com.sics.flink.connector.yashandb.constant.SinkSemantic;
import java.time.Duration;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.factories.FactoryUtil;

/** Options for the JDBC connector. */
@PublicEvolving
public class JdbcConnectorOptions {

  public static final ConfigOption<String> URL =
      ConfigOptions.key("url")
          .stringType()
          .noDefaultValue()
          .withDescription("The JDBC database URL.");

  public static final ConfigOption<String> HOSTNAME =
      ConfigOptions.key("hostname")
          .stringType()
          .noDefaultValue()
          .withDescription("IP address or hostname of the database server.");

  public static final ConfigOption<Integer> PORT =
      ConfigOptions.key("port")
          .intType()
          .defaultValue(1521)
          .withDescription("Integer port number of the Oracle database server.");

  public static final ConfigOption<String> TABLE_NAME =
      ConfigOptions.key("table-name")
          .stringType()
          .noDefaultValue()
          .withDescription("The JDBC table name.");

  public static final ConfigOption<String> SCHEMA_NAME =
      ConfigOptions.key("schema-name")
          .stringType()
          .noDefaultValue()
          .withDescription("The JDBC schema name.");

  public static final ConfigOption<String> USERNAME =
      ConfigOptions.key("username")
          .stringType()
          .noDefaultValue()
          .withDescription("The JDBC user name.");

  public static final ConfigOption<String> PASSWORD =
      ConfigOptions.key("password")
          .stringType()
          .noDefaultValue()
          .withDescription("The JDBC password.");

  public static final ConfigOption<Boolean> INVERT_BIT_TYPE_DATA =
      ConfigOptions.key("invert-bit-type-data")
          .booleanType()
          .defaultValue(true)
          .withDescription("The JDBC invert bit type data.");

  public static final ConfigOption<Boolean> BULK_LOAD_ENABLE =
      ConfigOptions.key("bulk-load-enable")
          .booleanType()
          .defaultValue(false)
          .withDescription("The YashanDB JDBC bulk load mode, only support lsc table.");

  public static final ConfigOption<String> DRIVER =
      ConfigOptions.key("driver")
          .stringType()
          .noDefaultValue()
          .withDescription(
              "The class name of the JDBC driver to use to connect to this URL. "
                  + "If not set, it will automatically be derived from the URL.");

  public static final ConfigOption<Duration> MAX_RETRY_TIMEOUT =
      ConfigOptions.key("connection.max-retry-timeout")
          .durationType()
          .defaultValue(Duration.ofSeconds(60))
          .withDescription("Maximum timeout between retries.");

  public static final ConfigOption<Integer> SINK_PARALLELISM = FactoryUtil.SINK_PARALLELISM;

  // -----------------------------------------------------------------------------------------
  // Scan options
  // -----------------------------------------------------------------------------------------

  public static final ConfigOption<String> SCAN_PARTITION_COLUMN =
      ConfigOptions.key("scan.partition.column")
          .stringType()
          .noDefaultValue()
          .withDescription("The column name used for partitioning the input.");

  public static final ConfigOption<Integer> SCAN_PARTITION_NUM =
      ConfigOptions.key("scan.partition.num")
          .intType()
          .noDefaultValue()
          .withDescription("The number of partitions.");

  public static final ConfigOption<Long> SCAN_PARTITION_LOWER_BOUND =
      ConfigOptions.key("scan.partition.lower-bound")
          .longType()
          .noDefaultValue()
          .withDescription("The smallest value of the first partition.");

  public static final ConfigOption<Long> SCAN_PARTITION_UPPER_BOUND =
      ConfigOptions.key("scan.partition.upper-bound")
          .longType()
          .noDefaultValue()
          .withDescription("The largest value of the last partition.");

  public static final ConfigOption<Integer> SCAN_FETCH_SIZE =
      ConfigOptions.key("scan.fetch-size")
          .intType()
          .defaultValue(0)
          .withDescription(
              "Gives the reader a hint as to the number of rows that should be fetched "
                  + "from the database per round-trip when reading. "
                  + "If the value is zero, this hint is ignored.");

  public static final ConfigOption<Boolean> SCAN_AUTO_COMMIT =
      ConfigOptions.key("scan.auto-commit")
          .booleanType()
          .defaultValue(true)
          .withDescription("Sets whether the driver is in auto-commit mode.");

  // -----------------------------------------------------------------------------------------
  // Lookup options
  // -----------------------------------------------------------------------------------------

  @Deprecated
  public static final ConfigOption<Long> LOOKUP_CACHE_MAX_ROWS =
      ConfigOptions.key("lookup.cache.max-rows")
          .longType()
          .defaultValue(-1L)
          .withDescription(
              "The max number of rows of lookup cache, over this value, the oldest rows will "
                  + "be eliminated. \"cache.max-rows\" and \"cache.ttl\" options must all be specified if any of them is "
                  + "specified.");

  @Deprecated
  public static final ConfigOption<Duration> LOOKUP_CACHE_TTL =
      ConfigOptions.key("lookup.cache.ttl")
          .durationType()
          .defaultValue(Duration.ofSeconds(10))
          .withDescription("The cache time to live.");

  @Deprecated
  public static final ConfigOption<Integer> LOOKUP_MAX_RETRIES =
      ConfigOptions.key("lookup.max-retries")
          .intType()
          .defaultValue(3)
          .withDescription("The max retry times if lookup database failed.");

  @Deprecated
  public static final ConfigOption<Boolean> LOOKUP_CACHE_MISSING_KEY =
      ConfigOptions.key("lookup.cache.caching-missing-key")
          .booleanType()
          .defaultValue(true)
          .withDescription("Flag to cache missing key. true by default");

  // write config options
  public static final ConfigOption<Integer> SINK_BUFFER_FLUSH_MAX_ROWS =
      ConfigOptions.key("sink.buffer-flush.max-rows")
          .intType()
          .defaultValue(100)
          .withDescription(
              "The flush max size (includes all append, upsert and delete records), over this number"
                  + " of records, will flush data.");

  public static final ConfigOption<Duration> SINK_BUFFER_FLUSH_INTERVAL =
      ConfigOptions.key("sink.buffer-flush.interval")
          .durationType()
          .defaultValue(Duration.ofSeconds(1))
          .withDescription(
              "The flush interval mills, over this time, asynchronous threads will flush data.");

  public static final ConfigOption<Integer> SINK_MAX_RETRIES =
      ConfigOptions.key("sink.max-retries")
          .intType()
          .defaultValue(3)
          .withDescription("The max retry times if writing records to database failed.");

  public static final ConfigOption<String> SINK_SEMANTIC =
      ConfigOptions.key("sink.semantic")
          .stringType()
          .defaultValue(SinkSemantic.AT_LEAST_ONCE.getName())
          .withDescription("Fault tolerance guarantee. `at-least-once` or `exactly-once`");

  public static final ConfigOption<Boolean> SCAN_INCREMENTAL_SNAPSHOT_ENABLED =
      ConfigOptions.key("scan.incremental.snapshot.enabled")
          .booleanType()
          .defaultValue(true)
          .withDescription(
              "Incremental snapshot is a new mechanism to read snapshot of a table. "
                  + "Compared to the old snapshot mechanism, the incremental snapshot has many advantages, including:\n"
                  + "(1) source can be parallel during snapshot reading, \n"
                  + "(2) source can perform checkpoints in the chunk granularity during snapshot reading, \n"
                  + "(3) source doesn't need to acquire global read lock (FLUSH TABLES WITH READ LOCK) before snapshot reading.\n"
                  + "For MySQL, if you would like the source run in parallel, each parallel reader should have an unique server id, "
                  + "so the 'server-id' must be a range like '5400-6400', and the range must be larger than the parallelism.");
  public static final ConfigOption<Integer> SCAN_INCREMENTAL_SNAPSHOT_CHUNK_SIZE =
      ConfigOptions.key("scan.incremental.snapshot.chunk.size")
          .intType()
          .defaultValue(8096)
          .withDescription(
              "The chunk size (number of rows) of table snapshot, captured tables are split into multiple chunks when read the snapshot of table.");

  public static final ConfigOption<Integer> SCAN_SNAPSHOT_FETCH_SIZE =
      ConfigOptions.key("scan.snapshot.fetch.size")
          .intType()
          .defaultValue(1024)
          .withDescription("The maximum fetch size for per poll when read table snapshot.");

  public static final ConfigOption<String> SCAN_STARTUP_MODE =
      ConfigOptions.key("scan.startup.mode")
          .stringType()
          .defaultValue("initial")
          .withDescription(
              "Optional startup mode for CDC consumer, valid enumerations are "
                  + "\"initial\", \"earliest-offset\", \"latest-offset\", \"timestamp\"\n"
                  + "or \"specific-offset\"");

  public static final ConfigOption<String> SCAN_STARTUP_SPECIFIC_OFFSET_FILE =
      ConfigOptions.key("scan.startup.specific-offset.file")
          .stringType()
          .noDefaultValue()
          .withDescription("Optional offsets used in case of \"specific-offset\" startup mode");

  public static final ConfigOption<Integer> SCAN_STARTUP_SPECIFIC_OFFSET_POS =
      ConfigOptions.key("scan.startup.specific-offset.pos")
          .intType()
          .noDefaultValue()
          .withDescription("Optional offsets used in case of \"specific-offset\" startup mode");

  public static final ConfigOption<Long> SCAN_STARTUP_TIMESTAMP_MILLIS =
      ConfigOptions.key("scan.startup.timestamp-millis")
          .longType()
          .noDefaultValue()
          .withDescription("Optional timestamp used in case of \"timestamp\" startup mode");

  public static final ConfigOption<Integer> CHUNK_META_GROUP_SIZE =
      ConfigOptions.key("chunk-meta.group.size")
          .intType()
          .defaultValue(1000)
          .withDescription(
              "The group size of chunk meta, if the meta size exceeds the group size, the meta will be divided into multiple groups.");

  public static final ConfigOption<Double> SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND =
      ConfigOptions.key("chunk-key.even-distribution.factor.upper-bound")
          .doubleType()
          .defaultValue(1000.0d)
          .withFallbackKeys("split-key.even-distribution.factor.upper-bound")
          .withDescription(
              "The upper bound of chunk key distribution factor. The distribution factor is used to determine whether the"
                  + " table is evenly distribution or not."
                  + " The table chunks would use evenly calculation optimization when the data distribution is even,"
                  + " and the query for splitting would happen when it is uneven."
                  + " The distribution factor could be calculated by (MAX(id) - MIN(id) + 1) / rowCount.");

  public static final ConfigOption<Double> SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND =
      ConfigOptions.key("chunk-key.even-distribution.factor.lower-bound")
          .doubleType()
          .defaultValue(0.05d)
          .withFallbackKeys("split-key.even-distribution.factor.lower-bound")
          .withDescription(
              "The lower bound of chunk key distribution factor. The distribution factor is used to determine whether the"
                  + " table is evenly distribution or not."
                  + " The table chunks would use evenly calculation optimization when the data distribution is even,"
                  + " and the query for splitting would happen when it is uneven."
                  + " The distribution factor could be calculated by (MAX(id) - MIN(id) + 1) / rowCount.");

  public static final ConfigOption<Boolean> SCAN_INCREMENTAL_CLOSE_IDLE_READER_ENABLED =
      ConfigOptions.key("scan.incremental.close-idle-reader.enabled")
          .booleanType()
          .defaultValue(false)
          .withDescription(
              "Whether to close idle readers at the end of the snapshot phase. This feature depends on "
                  + "FLIP-147: Support Checkpoints After Tasks Finished. The flink version is required to be "
                  + "greater than or equal to 1.14 when enabling this feature.");

  public static final ConfigOption<Boolean> SCAN_INCREMENTAL_SNAPSHOT_BACKFILL_SKIP =
      ConfigOptions.key("scan.incremental.snapshot.backfill.skip")
          .booleanType()
          .defaultValue(false)
          .withDescription(
              "Whether to skip backfill in snapshot reading phase. If backfill is skipped, changes on captured tables during snapshot phase will be consumed later in change log reading phase instead of being merged into the snapshot.WARNING: Skipping backfill might lead to data inconsistency because some change log events happened within the snapshot phase might be replayed (only at-least-once semantic is promised). For example updating an already updated value in snapshot, or deleting an already deleted entry in snapshot. These replayed change log events should be handled specially.");

  public static final ConfigOption<Boolean> SCAN_NEWLY_ADDED_TABLE_ENABLED =
      ConfigOptions.key("scan.newly-added-table.enabled")
          .booleanType()
          .defaultValue(false)
          .withDescription(
              "Whether capture the newly added tables when restoring from a savepoint/checkpoint or not, by default is false.");
  public static final ConfigOption<Duration> CONNECT_TIMEOUT =
      ConfigOptions.key("connect.timeout")
          .durationType()
          .defaultValue(Duration.ofSeconds(30))
          .withDescription(
              "The maximum time that the connector should wait after trying to connect to the database server before timing out.");

  public static final ConfigOption<Integer> CONNECTION_POOL_SIZE =
      ConfigOptions.key("connection.pool.size")
          .intType()
          .defaultValue(20)
          .withDescription("The connection pool size.");

  public static final ConfigOption<Integer> CONNECT_MAX_RETRIES =
      ConfigOptions.key("connect.max-retries")
          .intType()
          .defaultValue(3)
          .withDescription(
              "The max retry times that the connector should retry to build database server connection.");

  public static final ConfigOption<Integer> YSTREAM_CONNECT_MAX_RETRIES =
      ConfigOptions.key("ystream.connect.max-retries")
          .intType()
          .defaultValue(Integer.MAX_VALUE)
          .withDescription(
              "The max retry times that the connector should retry to build ystream connection. "
                  + "Default is Integer.MAX_VALUE which means infinite retry until success.");

  public static final ConfigOption<String> SERVER_TIME_ZONE =
      ConfigOptions.key("server-time-zone")
          .stringType()
          .defaultValue("UTC")
          .withDescription("The session time zone in database server.");

  public static final ConfigOption<String> SCAN_INCREMENTAL_SNAPSHOT_CHUNK_KEY_COLUMN =
      ConfigOptions.key("scan.incremental.snapshot.chunk.key-column")
          .stringType()
          .noDefaultValue()
          .withDescription(
              "The chunk key of table snapshot, captured tables are split into multiple chunks by a chunk key when read the snapshot of table."
                  + "By default, the chunk key is the first column of the primary key and the chunk key is the RowId in oracle."
                  + "This column must be a column of the primary key.");

  public static final Integer DEFAULT_MAX_QUEUE_SIZE = 8192;

  public static final ConfigOption<Integer> MAX_QUEUE_SIZE =
      ConfigOptions.key("max.queue.size")
          .intType()
          .defaultValue(DEFAULT_MAX_QUEUE_SIZE)
          .withDescription(
              "Maximum size of the queue for change events read from the database log but not yet recorded or forwarded. Defaults to "
                  + DEFAULT_MAX_QUEUE_SIZE
                  + ", and should always be larger than the maximum batch size.");

  public static final ConfigOption<Integer> MAX_RETRIES =
      ConfigOptions.key("lookup.max-retries")
          .intType()
          .defaultValue(3)
          .withDescription("The maximum allowed retries if a lookup operation fails");

  //  ------------------------------------------- ystream options
  // ------------------------------------------------------
  // Ystream options refer to:
  // https://cod-doc.yasdb.com/yashandb/23.2/zh/%E5%BC%80%E5%8F%91%E6%89%8B%E5%86%8C/YStream%E5%8F%82%E8%80%83%E6%89%8B%E5%86%8C/YStream%E5%AE%A2%E6%88%B7%E7%AB%AF%E4%BD%BF%E7%94%A8%E4%BB%8B%E7%BB%8D.html

  public static final ConfigOption<Integer> YSTREAM_PARALLEL =
      ConfigOptions.key("ystream.parallel")
          .intType()
          .defaultValue(4)
          .withDescription(
              "Redo parses the concurrent number of threads. Increasing the concurrent number of parsing threads can improve performance "
                  + "but will consume more resources. Please configure this value reasonably.");

  public static final ConfigOption<Integer> YSTREAM_TXN_AGE_SPILL_THRESHOLD =
      ConfigOptions.key("ystream.txnAgeSpillThreshold")
          .intType()
          .defaultValue(600)
          .withDescription(
              "The time threshold triggered by LCR overflow, in seconds. "
                  + "During the parsing process, if a transaction is not committed for a long time and the waiting time exceeds this value, "
                  + "the transaction's LCR will overflow to the system table for persistence and memory release. "
                  + "The logs corresponding to such LCR do not need to be parsed repeatedly, and users can clean up the archived logs as needed.");

  public static final ConfigOption<String> YSTREAM_TXN_LCR_SPILL_THRESHOLD =
      ConfigOptions.key("ystream.txnLcrSpillThreshold")
          .stringType()
          .defaultValue("128M")
          .withDescription(
              "The memory usage threshold triggered by LCR overflow, measured in bytes. "
                  + "During the parsing process, if a transaction occupies more than this value of memory, "
                  + "its LCR will overflow to the system table for persistence and release of memory. "
                  + "The logs corresponding to such LCR do not need to be parsed repeatedly, "
                  + "and users can clean up the archived logs as needed.");

  public static final ConfigOption<Integer> YSTREAM_CHECKPOINT_INTERVAL =
      ConfigOptions.key("ystream.checkpointInterval")
          .intType()
          .defaultValue(3)
          .withDescription(
              "The interval between checkpoint executions, measured in seconds. "
                  + "Each checkpoint will persist the latest restart recovery point in the system table. "
                  + "After setting the latest applied position on the client side, "
                  + "it needs to wait for a checkpoint interval before it can be perceived by the database.");

  public static final ConfigOption<Integer> YSTREAM_QUEUE_SIZE =
      ConfigOptions.key("ystream.queueSize")
          .intType()
          .defaultValue(128)
          .withDescription(
              "The length of the YStream client's built-in "
                  + "blocking queue is directly obtained from this queue when retrieving incremental logical logs,"
                  + " with a default value of 128.");

  public static final ConfigOption<Integer> YSTREAM_POLL_TIMEOUT =
      ConfigOptions.key("ystream.pollTimeout")
          .intType()
          .defaultValue(10)
          .withDescription(
              "The timeout (in seconds) for obtaining the next result from the blocking queue,"
                  + " with a default value of 10.");

  public static final ConfigOption<Integer> YSTREAM_CLIENT_RESPONSE_TIMEOUT =
      ConfigOptions.key("ystream.clientResponseTimeout")
          .intType()
          .defaultValue(60)
          .withDescription(
              "The maximum time (in seconds) that the YStream server can wait for a response from the YStream client,"
                  + " with a default value of 60.");

  public static final ConfigOption<String> YSTREAM_SERVER_NAME =
      ConfigOptions.key("ystream.serverName")
          .stringType()
          .noDefaultValue()
          .withDescription(
              "ystream服务名，用于启动ystream服务的，请保证该名称在”SELECT SERVER_NAME  FROM \"V_$YSTREAM_SERVER\"“中不会重复。");

  public static final ConfigOption<Boolean> YSTREAM_MANUAL_SERVER =
      ConfigOptions.key("ystream.manualServer")
          .booleanType()
          .defaultValue(true)
          .withDescription(
              "是否使用手动模式配置ystream server。默认为true，表示使用用户手动在数据库中配置的ystream server，"
                  + "项目不会自动创建和删除。设置为false时，项目会自动创建和删除ystream server。");

  private JdbcConnectorOptions() {}
}
