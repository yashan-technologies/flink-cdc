package com.sics.flink.connector.yashandb.internal;

import com.sics.flink.connector.yashandb.JdbcExecutionOptions;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.internal.options.JdbcDmlOptions;
import com.sics.flink.connector.yashandb.internal.options.JdbcOptions;
import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.table.JdbcDynamicOutputFormatBuilder;
import com.yashandb.jdbc.YasTypes;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.accumulators.*;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.api.common.externalresource.ExternalResourceInfo;
import org.apache.flink.api.common.functions.AbstractRichFunction;
import org.apache.flink.api.common.functions.BroadcastVariableInitializer;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.junit.jupiter.api.Test;

class GenericJdbcSinkFunctionTest {

  @Test
  void open() throws Exception {

    JdbcOptions jdbcOptions =
        new JdbcOptions.Builder()
            .setSchemaName("CDC")
            .setDBUrl("jdbc:yasdb://127.0.0.1:11688/CDC")
            .setDialect(new YashandbDialect())
            .setParallelism(1)
            .setPassword("YashanDB@123")
            .setUsername("CDC")
            .setTableName("SINK")
            .build();

    JdbcDmlOptions dmlOptions =
        new JdbcDmlOptions.JdbcDmlOptionsBuilder()
            .withDialect(new YashandbDialect())
            .withFieldNames(new String[] {"ID", "COLUMN1"})
            .withKeyFields(new String[] {"ID"})
            .withTableName("SINK")
            .withSchemaName("CDC")
            .withFieldTypes(new int[] {YasTypes.DECIMAL, YasTypes.NVARCHAR})
            .build();

    ArrayList<TableColumn> tableColumns = new ArrayList<>();
    tableColumns.add(new TableColumn("ID", YasTypes.DECIMAL));
    tableColumns.add(new TableColumn("COLUMN1", YasTypes.NVARCHAR));

    TableSchema tableSchema = new TableSchema(new TableId("CDC", "SINK"), tableColumns);

    TypeInformation<RowData> typeInformation =
        new TypeInformation<RowData>() {
          @Override
          public boolean isBasicType() {
            return false;
          }

          @Override
          public boolean isTupleType() {
            return false;
          }

          @Override
          public int getArity() {
            return 0;
          }

          @Override
          public int getTotalFields() {
            return 0;
          }

          @Override
          public Class<RowData> getTypeClass() {
            return null;
          }

          @Override
          public boolean isKeyType() {
            return false;
          }

          @Override
          public TypeSerializer<RowData> createSerializer(ExecutionConfig config) {
            return new TypeSerializer<RowData>() {
              @Override
              public boolean isImmutableType() {
                return false;
              }

              @Override
              public TypeSerializer<RowData> duplicate() {
                return null;
              }

              @Override
              public RowData createInstance() {
                return null;
              }

              @Override
              public RowData copy(RowData from) {
                return null;
              }

              @Override
              public RowData copy(RowData from, RowData reuse) {
                return null;
              }

              @Override
              public int getLength() {
                return 0;
              }

              @Override
              public void serialize(RowData record, DataOutputView target) throws IOException {}

              @Override
              public RowData deserialize(DataInputView source) throws IOException {
                return null;
              }

              @Override
              public RowData deserialize(RowData reuse, DataInputView source) throws IOException {
                return null;
              }

              @Override
              public void copy(DataInputView source, DataOutputView target) throws IOException {}

              @Override
              public boolean equals(Object obj) {
                return false;
              }

              @Override
              public int hashCode() {
                return 0;
              }

              @Override
              public TypeSerializerSnapshot<RowData> snapshotConfiguration() {
                return null;
              }
            };
          }

          @Override
          public String toString() {
            return "";
          }

          @Override
          public boolean equals(Object obj) {
            return false;
          }

          @Override
          public int hashCode() {
            return 0;
          }

          @Override
          public boolean canEqual(Object obj) {
            return false;
          }
        };

    JdbcExecutionOptions jdbcExecutionOptions = new JdbcExecutionOptions.Builder().build();
    final JdbcDynamicOutputFormatBuilder builder = new JdbcDynamicOutputFormatBuilder();

    builder.setJdbcOptions(jdbcOptions);
    builder.setJdbcDmlOptions(dmlOptions);
    builder.setJdbcExecutionOptions(jdbcExecutionOptions);
    builder.setRowDataTypeInfo(typeInformation);

    DataType idType = DataTypes.DECIMAL(10, 0); // 或 DataTypes.BIGINT()
    DataType column1Type = DataTypes.VARCHAR(50); // 或 DataTypes.STRING()

    DataType[] fieldDataTypes = new DataType[] {idType, column1Type};

    builder.setFieldDataTypes(fieldDataTypes);
    GenericJdbcSinkFunction<RowData> sinkFunction = new GenericJdbcSinkFunction<>(builder.build());
    Configuration configuration = new Configuration();

    RuntimeContext mock =
        new RuntimeContext() {
          @Override
          public JobID getJobId() {
            return null;
          }

          @Override
          public String getTaskName() {
            return "";
          }

          @Override
          public MetricGroup getMetricGroup() {
            return null;
          }

          @Override
          public int getNumberOfParallelSubtasks() {
            return 0;
          }

          @Override
          public int getMaxNumberOfParallelSubtasks() {
            return 0;
          }

          @Override
          public int getIndexOfThisSubtask() {
            return 0;
          }

          @Override
          public int getAttemptNumber() {
            return 0;
          }

          @Override
          public String getTaskNameWithSubtasks() {
            return "";
          }

          @Override
          public ExecutionConfig getExecutionConfig() {
            return new ExecutionConfig();
          }

          @Override
          public ClassLoader getUserCodeClassLoader() {
            return null;
          }

          @Override
          public void registerUserCodeClassLoaderReleaseHookIfAbsent(
              String releaseHookName, Runnable releaseHook) {}

          @Override
          public <V, A extends Serializable> void addAccumulator(
              String name, Accumulator<V, A> accumulator) {}

          @Override
          public <V, A extends Serializable> Accumulator<V, A> getAccumulator(String name) {
            return null;
          }

          @Override
          public IntCounter getIntCounter(String name) {
            return null;
          }

          @Override
          public LongCounter getLongCounter(String name) {
            return null;
          }

          @Override
          public DoubleCounter getDoubleCounter(String name) {
            return null;
          }

          @Override
          public Histogram getHistogram(String name) {
            return null;
          }

          @Override
          public Set<ExternalResourceInfo> getExternalResourceInfos(String resourceName) {
            return null;
          }

          @Override
          public boolean hasBroadcastVariable(String name) {
            return false;
          }

          @Override
          public <RT> List<RT> getBroadcastVariable(String name) {
            return null;
          }

          @Override
          public <T, C> C getBroadcastVariableWithInitializer(
              String name, BroadcastVariableInitializer<T, C> initializer) {
            return null;
          }

          @Override
          public DistributedCache getDistributedCache() {
            return null;
          }

          @Override
          public <T> ValueState<T> getState(ValueStateDescriptor<T> stateProperties) {
            return null;
          }

          @Override
          public <T> ListState<T> getListState(ListStateDescriptor<T> stateProperties) {
            return null;
          }

          @Override
          public <T> ReducingState<T> getReducingState(ReducingStateDescriptor<T> stateProperties) {
            return null;
          }

          @Override
          public <IN, ACC, OUT> AggregatingState<IN, OUT> getAggregatingState(
              AggregatingStateDescriptor<IN, ACC, OUT> stateProperties) {
            return null;
          }

          @Override
          public <UK, UV> MapState<UK, UV> getMapState(MapStateDescriptor<UK, UV> stateProperties) {
            return null;
          }
        };

    Field runtimeContextField = AbstractRichFunction.class.getDeclaredField("runtimeContext");
    runtimeContextField.setAccessible(true);
    runtimeContextField.set(sinkFunction, mock);
    sinkFunction.open(configuration);
  }
}
