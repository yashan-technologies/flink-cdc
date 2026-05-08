package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.constant.Constant;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.source.cdc.assigner.HybridSplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.SnapshotSplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.SplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.StreamSplitAssigner;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.HybridPendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsStateSerializer;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.YstreamDeserializationSchema;
import com.sics.flink.connector.yashandb.source.cdc.reader.IncrementalSourceReaderContext;
import com.sics.flink.connector.yashandb.source.cdc.reader.IncrementalSourceSplitReader;
import com.sics.flink.connector.yashandb.source.cdc.reader.YashanDBEmitRecorder;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecords;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.function.Supplier;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.core.io.SimpleVersionedSerializer;

public class YashanDBIncrementalSource<T>
    implements Source<T, SourceSplitBase, PendingSplitsState>, ResultTypeQueryable<T> {

  private static final long serialVersionUID = 1L;

  protected final YashanDBSourceConfigFactory configFactory;
  protected final YashandbDialect dialect;
  protected final YstreamDeserializationSchema<T> deserializationSchema;

  protected final SourceSplitSerializer sourceSplitSerializer;

  public YashanDBIncrementalSource(
      YashanDBSourceConfigFactory configFactory,
      YashandbDialect dialect,
      YstreamDeserializationSchema<T> deserializationSchema) {
    this.configFactory = configFactory;
    this.dialect = dialect;
    this.deserializationSchema = deserializationSchema;
    this.sourceSplitSerializer = new SourceSplitSerializer();
  }

  public static <T> YashanDBSourceBuilder<T> newBuilder() {
    return new YashanDBSourceBuilder<>();
  }

  @Override
  public Boundedness getBoundedness() {
    YashanDBSourceConfig config = configFactory.create(0);
    if (config.getStartupOptions().isSnapshotOnly()) {
      return Boundedness.BOUNDED;
    } else {
      return Boundedness.CONTINUOUS_UNBOUNDED;
    }
  }

  @Override
  public SplitEnumerator<SourceSplitBase, PendingSplitsState> restoreEnumerator(
      SplitEnumeratorContext<SourceSplitBase> enumContext, PendingSplitsState checkpoint)
      throws Exception {
    YashanDBSourceConfig config = configFactory.create(0);
    final SplitAssigner splitAssigner;
    if (checkpoint instanceof StreamPendingSplitsState) {
      splitAssigner = new StreamSplitAssigner(config, (StreamPendingSplitsState) checkpoint);
    } else if (checkpoint instanceof HybridPendingSplitsState) {
      splitAssigner =
          new HybridSplitAssigner(
              config, enumContext.currentParallelism(), (HybridPendingSplitsState) checkpoint);
    } else {
      throw new UnsupportedOperationException(
          "Unsupported restored PendingSplitsState: " + checkpoint);
    }

    return new YashanDBIncrementalSourceEnumerator(
        enumContext, config, splitAssigner, getBoundedness());
  }

  @Override
  public SplitEnumerator<SourceSplitBase, PendingSplitsState> createEnumerator(
      SplitEnumeratorContext<SourceSplitBase> splitEnumeratorContext) throws Exception {
    YashanDBSourceConfig config = configFactory.create(0);
    // check ystream serverName
    checkYStreamServerName(config);
    final SplitAssigner splitAssigner;
    if (config.getStartupOptions().isSnapshotOnly()) {
      splitAssigner =
          new SnapshotSplitAssigner(config, splitEnumeratorContext.currentParallelism());
    } else if (config.getStartupOptions().isStreamOnly()) {
      splitAssigner = new StreamSplitAssigner(config);
    } else {
      splitAssigner = new HybridSplitAssigner(config, splitEnumeratorContext.currentParallelism());
    }
    return new YashanDBIncrementalSourceEnumerator(
        splitEnumeratorContext, config, splitAssigner, getBoundedness());
  }

  private void checkYStreamServerName(YashanDBSourceConfig config) throws SQLException {
    // 查询是否存在YStream服务，存在删除
    ResultSet resultSet = null;
    try (Connection connection = YashanDBQueryUtils.createConnecion(config);
        Statement statement = connection.createStatement()) {
      String ystreamServerName = config.getYstreamServerName();

      // 如果是手动模式（ystreamManualServer=true），则检查server是否存在，不存在则抛出异常
      // 如果是自动模式（ystreamManualServer=false），则删除已存在的server以便重新创建
      if (config.isYstreamManualServer()) {
        resultSet =
            statement.executeQuery(
                String.format(
                    "select STATUS from SYS.V_$YSTREAM_SERVER where SERVER_NAME = '%s'",
                    ystreamServerName));
        // 检查server是否存在
        if (!resultSet.next()) {
          throw new IllegalArgumentException(
              String.format(
                  "The ystream server '%s' does not exist in the database. "
                      + "Please manually create the YStream server in the database first. "
                      + "To create a YStream server manually, execute: "
                      + "EXEC DBMS_YSTREAM_ADM.CREATE('%s', 'username', start_scn); "
                      + "EXEC DBMS_YSTREAM_ADM.ADD_TABLES('%s', 'table1,table2', 'schema'); "
                      + "EXEC DBMS_YSTREAM_ADM.START('%s');\n"
                      + " For detailed documentation, please refer to https://doc.yashandb.com/ecosystem/23.4/zh/Data-Integration/Flink.html#yashandb-cdc.",
                  ystreamServerName, ystreamServerName, ystreamServerName, ystreamServerName));
        }
        // 检查server状态是否是STARTED
        String status = resultSet.getString("STATUS");
        if (!"STARTED".equalsIgnoreCase(status)) {
          throw new IllegalArgumentException(
              String.format(
                  "The ystream server '%s' status is '%s', but expected 'STARTED'. "
                      + "Please start the YStream server first using: "
                      + "EXEC DBMS_YSTREAM_ADM.START('%s');\n"
                      + "For detailed documentation, please refer to https://doc.yashandb.com/ecosystem/23.4/zh/Data-Integration/Flink.html#yashandb-cdc.",
                  ystreamServerName, status, ystreamServerName));
        }
      } else {
        resultSet =
            statement.executeQuery(
                String.format(
                    "select 1 from SYS.V_$YSTREAM_SERVER where SERVER_NAME = '%s'",
                    ystreamServerName));
        // 存在删除该YStream服务
        if (resultSet.next()) {
          try {
            statement.execute(String.format("EXEC DBMS_YSTREAM_ADM.STOP('%s')", ystreamServerName));
            statement.execute(String.format("EXEC DBMS_YSTREAM_ADM.DROP('%s')", ystreamServerName));
          } catch (SQLException e) {
            throw new SQLException(
                String.format("The ystream server %s stop and deletion failed", ystreamServerName),
                e);
          }
        }
      }

      // 检查server数量限制
      resultSet = statement.executeQuery("select count(*) from SYS.V_$YSTREAM_SERVER");
      if (resultSet.next()) {
        int size = resultSet.getInt(1);
        if (size >= Constant.YSTREAM_LIMIT_SIZE) {
          throw new IllegalArgumentException(
              "The number of YStream server in the database has reached 32, and YashanDB's YStream server supports a maximum of 32. "
                  + "Please manually execute 'EXEC DBMS_YSTREAM_ADM.DROP('ystream_server')' to delete the YStream server in' select * from V_$YSTREAM_SERVER'");
        }
      }
    } finally {
      if (resultSet != null) {
        resultSet.close();
      }
    }
  }

  @Override
  public SimpleVersionedSerializer getSplitSerializer() {
    return sourceSplitSerializer;
  }

  @Override
  public SimpleVersionedSerializer getEnumeratorCheckpointSerializer() {
    SourceSplitSerializer sourceSplitSerializer = (SourceSplitSerializer) getSplitSerializer();
    return new PendingSplitsStateSerializer(sourceSplitSerializer);
  }

  @Override
  public SourceReader createReader(SourceReaderContext sourceReaderContext) throws Exception {
    YashanDBSourceConfig config = configFactory.create(sourceReaderContext.getIndexOfSubtask());
    FutureCompletingBlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue =
        new FutureCompletingBlockingQueue<>();
    // TODO: 是否需要 sourceReaderContext.metricGroup()

    IncrementalSourceReaderContext incrementalSourceReaderContext =
        new IncrementalSourceReaderContext(sourceReaderContext);

    // 拆表读取
    Supplier<IncrementalSourceSplitReader<YashanDBSourceConfig>> splitReaderSupplier =
        () ->
            new IncrementalSourceSplitReader<>(
                sourceReaderContext.getIndexOfSubtask(),
                dialect,
                config,
                incrementalSourceReaderContext);

    YashanDBEmitRecorder<T> yashanDBEmitRecorder =
        new YashanDBEmitRecorder<>(deserializationSchema);

    return new YashanDBSourceReader<>(
        elementsQueue,
        splitReaderSupplier,
        yashanDBEmitRecorder,
        sourceReaderContext.getConfiguration(),
        config,
        incrementalSourceReaderContext);
  }

  @Override
  public TypeInformation<T> getProducedType() {
    return deserializationSchema.getProducedType();
  }
}
