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

import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.CONNECT_TIMEOUT;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.HOSTNAME;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.MAX_QUEUE_SIZE;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.PORT;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SCAN_FETCH_SIZE;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SCAN_INCREMENTAL_SNAPSHOT_CHUNK_KEY_COLUMN;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SCAN_INCREMENTAL_SNAPSHOT_CHUNK_SIZE;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SCAN_STARTUP_MODE;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND;
import static com.sics.flink.connector.yashandb.table.JdbcConnectorOptions.YSTREAM_SERVER_NAME;

import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.InternalJdbcConnectionOptions;
import com.sics.flink.connector.yashandb.internal.options.JdbcReadOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.YashanDBSourceBuilder;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.RowDataYstreamDeserializeSchema;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.YstreamDeserializationSchema;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import javax.annotation.Nullable;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A {@link DynamicTableSource} for YashanDB. */
@Internal
public class YashanDBCdcDynamicTableSource
    implements ScanTableSource,
        LookupTableSource,
        SupportsProjectionPushDown,
        SupportsLimitPushDown,
        SupportsFilterPushDown {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBCdcDynamicTableSource.class);

  private final InternalJdbcConnectionOptions options;
  private final JdbcReadOptions readOptions;
  private final int lookupMaxRetryTimes;
  @Nullable private final LookupCache cache;
  private DataType physicalRowDataType;
  private final String dialectName;
  private long limit = -1;
  private List<String> resolvedPredicates = new ArrayList<>();
  private ExecutorService executorService;
  private Serializable[] pushdownParams = new Serializable[0];
  private ReadableConfig config;

  public YashanDBCdcDynamicTableSource(
      ReadableConfig config,
      InternalJdbcConnectionOptions options,
      JdbcReadOptions readOptions,
      int lookupMaxRetryTimes,
      @Nullable LookupCache cache,
      DataType physicalRowDataType) {
    this.config = config;
    this.options = options;
    this.readOptions = readOptions;
    this.lookupMaxRetryTimes = lookupMaxRetryTimes;
    this.cache = cache;
    this.physicalRowDataType = physicalRowDataType;
    this.dialectName = options.getDialect().dialectName();
  }

  @Override
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    // JDBC only support non-nested look up keys
    String[] keyNames = new String[context.getKeys().length];
    for (int i = 0; i < keyNames.length; i++) {
      int[] innerKeyArr = context.getKeys()[i];
      Preconditions.checkArgument(
          innerKeyArr.length == 1, "JDBC only support non-nested look up keys");
      keyNames[i] = DataType.getFieldNames(physicalRowDataType).get(innerKeyArr[0]);
    }
    final RowType rowType = (RowType) physicalRowDataType.getLogicalType();
    JdbcRowDataLookupFunction lookupFunction =
        new JdbcRowDataLookupFunction(
            options,
            lookupMaxRetryTimes,
            DataType.getFieldNames(physicalRowDataType).toArray(new String[0]),
            DataType.getFieldDataTypes(physicalRowDataType).toArray(new DataType[0]),
            keyNames,
            rowType,
            resolvedPredicates,
            pushdownParams);
    if (cache != null) {
      return PartialCachingLookupProvider.of(lookupFunction, cache);
    } else {
      return LookupFunctionProvider.of(lookupFunction);
    }
  }

  @Override
  public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
    ThreadFactory threadFactory =
        new ThreadFactoryBuilder().setNameFormat("ystream-snapshot-reader-").build();
    this.executorService = Executors.newSingleThreadExecutor(threadFactory);
    RowType physicalDataType = (RowType) physicalRowDataType.getLogicalType();

    // 1、创建元数据转换器
    TypeInformation<RowData> typeInfo =
        runtimeProviderContext.createTypeInformation(physicalRowDataType);
    // 2、序列化器
    YstreamDeserializationSchema<RowData> deserializeSchema =
        RowDataYstreamDeserializeSchema.newBuilder()
            .setPhysicalRowType(physicalDataType)
            .setResultTypeInfo(typeInfo)
            .build();

    YashanDBIncrementalSource<RowData> incrementalSource =
        YashanDBSourceBuilder.<RowData>newBuilder()
            .url(options.getDbURL())
            .databaseList(options.getSchemaName())
            .schemaList(options.getSchemaName())
            .tableList("" + options.getSchemaName() + "." + options.getTableName() + "")
            .username(options.getUsername().get())
            .password(options.getPassword().get())
            .hostname(config.get(HOSTNAME))
            .port(config.get(PORT))
            .startupOptions(getStartupOptions(config))
            .deserializer(deserializeSchema)
            .splitSize(config.get(SCAN_INCREMENTAL_SNAPSHOT_CHUNK_SIZE))
            .fetchSize(config.get(SCAN_FETCH_SIZE))
            .connectTimeout(config.get(CONNECT_TIMEOUT))
            .distributionFactorUpper(config.get(SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND))
            .distributionFactorLower(config.get(SPLIT_KEY_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND))
            .chunkKeyColumn(config.get(SCAN_INCREMENTAL_SNAPSHOT_CHUNK_KEY_COLUMN))
            .ystreamOptions(YstreamOptions.getYstreamOptions(config))
            .maxQueueSize(config.get(MAX_QUEUE_SIZE))
            .ystreamServerName(config.get(YSTREAM_SERVER_NAME))
            .build();
    return SourceProvider.of(incrementalSource);
  }

  private static final String SCAN_STARTUP_MODE_VALUE_INITIAL = "initial";
  private static final String SCAN_STARTUP_MODE_VALUE_SNAPSHOT = "snapshot";
  private static final String SCAN_STARTUP_MODE_VALUE_LATEST = "latest-offset";

  private static StartupOptions getStartupOptions(ReadableConfig config) {
    String modeString = config.get(SCAN_STARTUP_MODE);

    switch (modeString.toLowerCase()) {
      case SCAN_STARTUP_MODE_VALUE_INITIAL:
        return StartupOptions.initial();
      case SCAN_STARTUP_MODE_VALUE_SNAPSHOT:
        return StartupOptions.snapshot();
      case SCAN_STARTUP_MODE_VALUE_LATEST:
        return StartupOptions.latest();
      default:
        throw new ValidationException(
            String.format(
                "Invalid value for option '%s'. Supported values are [%s, %s, %s], but was: %s",
                SCAN_STARTUP_MODE.key(),
                SCAN_STARTUP_MODE_VALUE_INITIAL,
                SCAN_STARTUP_MODE_VALUE_SNAPSHOT,
                SCAN_STARTUP_MODE_VALUE_LATEST,
                modeString));
    }
  }

  @Override
  public ChangelogMode getChangelogMode() {
    return ChangelogMode.all();
  }

  @Override
  public boolean supportsNestedProjection() {
    // JDBC doesn't support nested projection
    return false;
  }

  @Override
  public void applyProjection(int[][] projectedFields, DataType producedDataType) {
    this.physicalRowDataType = Projection.of(projectedFields).project(physicalRowDataType);
  }

  @Override
  public DynamicTableSource copy() {
    YashanDBCdcDynamicTableSource newSource =
        new YashanDBCdcDynamicTableSource(
            config, options, readOptions, lookupMaxRetryTimes, cache, physicalRowDataType);
    newSource.resolvedPredicates = new ArrayList<>(this.resolvedPredicates);
    newSource.pushdownParams = Arrays.copyOf(this.pushdownParams, this.pushdownParams.length);
    return newSource;
  }

  @Override
  public String asSummaryString() {
    return "JDBC:" + dialectName;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof YashanDBCdcDynamicTableSource)) {
      return false;
    }
    YashanDBCdcDynamicTableSource that = (YashanDBCdcDynamicTableSource) o;
    return Objects.equals(options, that.options)
        && Objects.equals(readOptions, that.readOptions)
        && Objects.equals(lookupMaxRetryTimes, that.lookupMaxRetryTimes)
        && Objects.equals(cache, that.cache)
        && Objects.equals(physicalRowDataType, that.physicalRowDataType)
        && Objects.equals(dialectName, that.dialectName)
        && Objects.equals(limit, that.limit)
        && Objects.equals(resolvedPredicates, that.resolvedPredicates)
        && Arrays.deepEquals(pushdownParams, that.pushdownParams);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        options,
        readOptions,
        lookupMaxRetryTimes,
        cache,
        physicalRowDataType,
        dialectName,
        limit,
        resolvedPredicates,
        pushdownParams);
  }

  @Override
  public void applyLimit(long limit) {
    this.limit = limit;
  }

  @Override
  public Result applyFilters(List<ResolvedExpression> filters) {
    List<ResolvedExpression> acceptedFilters = new ArrayList<>();
    List<ResolvedExpression> remainingFilters = new ArrayList<>();

    for (ResolvedExpression filter : filters) {
      Optional<ParameterizedPredicate> simplePredicate = parseFilterToPredicate(filter);
      if (simplePredicate.isPresent()) {
        acceptedFilters.add(filter);
        ParameterizedPredicate pred = simplePredicate.get();
        this.pushdownParams = ArrayUtils.addAll(this.pushdownParams, pred.getParameters());
        this.resolvedPredicates.add(pred.getPredicate());
      } else {
        remainingFilters.add(filter);
      }
    }

    return Result.of(acceptedFilters, remainingFilters);
  }

  private Optional<ParameterizedPredicate> parseFilterToPredicate(ResolvedExpression filter) {
    if (filter instanceof CallExpression) {
      CallExpression callExp = (CallExpression) filter;
      return callExp.accept(
          new JdbcFilterPushdownPreparedStatementVisitor(
              this.options.getDialect()::quoteIdentifier));
    }
    return Optional.empty();
  }

  private Serializable[][] replicatePushdownParamsForN(int n) {
    Serializable[][] allPushdownParams = new Serializable[n][pushdownParams.length];
    for (int i = 0; i < n; i++) {
      allPushdownParams[i] = this.pushdownParams;
    }
    return allPushdownParams;
  }
}
