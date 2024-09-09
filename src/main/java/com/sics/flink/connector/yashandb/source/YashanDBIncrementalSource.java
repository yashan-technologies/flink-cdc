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
    try (Connection connection = YashanDBQueryUtils.createConnecion(config);
        Statement statement = connection.createStatement()) {
      ResultSet resultSet =
          statement.executeQuery(
              String.format(
                  "select 1 from SYS.V_$YSTREAM_SERVER where SERVER_NAME = '%s'",
                  config.getYstreamServerName()));
      if (resultSet.next()) {
        throw new IllegalArgumentException(
            "YashanDB YStream serverName '"
                + config.getYstreamServerName()
                + "' has existed in database,"
                + " Please enter a non-existent option 'ystream.serverName' in V_$YSTREAM_SERVER.");
      }
      resultSet.close();
      ResultSet resultSet1 =
          statement.executeQuery(
              String.format(
                  "select count(*) from SYS.V_$YSTREAM_SERVER", config.getYstreamServerName()));
      if (resultSet1.next()) {
        int size = resultSet1.getInt(1);
        if (size >= Constant.YSTREAM_LIMIT_SIZE) {
          throw new IllegalArgumentException(
              "The number of YStream server in the database has reached 32, and YashanDB's YStream server supports a maximum of 32. "
                  + "Please manually execute 'EXEC DBMS_YSTREAM_ADM.DROP('ystream_server')' to delete the YStream server in' select * from V_$YSTREAM_SERVER'");
        }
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

    return new YashanDBSourceReader(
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
