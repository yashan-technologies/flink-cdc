package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.dialect.yashandb.YashandbDialect;
import com.sics.flink.connector.yashandb.source.assigner.SplitAssigner;
import com.sics.flink.connector.yashandb.source.assigner.StreamSplitAssigner;
import com.sics.flink.connector.yashandb.source.deserialization.JsonYstreamDeserializationSchema;
import com.sics.flink.connector.yashandb.source.deserialization.YstreamDeserializationSchema;
import com.sics.flink.connector.yashandb.source.reader.IncrementalSourceReaderContext;
import com.sics.flink.connector.yashandb.source.reader.IncrementalSourceSplitReader;
import com.sics.flink.connector.yashandb.source.reader.YashanDBEmitRecorder;
import com.sics.flink.connector.yashandb.split.SourceRecords;
import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import com.sics.flink.connector.yashandb.split.YashanDBSourceSplit;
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
import org.apache.flink.util.FlinkRuntimeException;

public class YashanDBIncrementalSource<T>
    implements Source<T, YashanDBSourceSplit, StreamPendingSplitsState>, ResultTypeQueryable<T> {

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

  public static YashanDBSourceBuilder newBuilder() {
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
  public SplitEnumerator<YashanDBSourceSplit, StreamPendingSplitsState> restoreEnumerator(
      SplitEnumeratorContext<YashanDBSourceSplit> enumContext, StreamPendingSplitsState checkpoint)
      throws Exception {
    YashanDBSourceConfig config = configFactory.create(0);
    final SplitAssigner splitAssigner;
    // TODO: 目前仅支持流式。
    if (checkpoint instanceof StreamPendingSplitsState) {
      splitAssigner =
          new StreamSplitAssigner(config, (StreamPendingSplitsState) checkpoint, dialect);
    } else {
      throw new UnsupportedOperationException(
          "Unsupported restored PendingSplitsState: " + checkpoint);
    }

    return new YashanDBIncrementalSourceEnumerator(
        enumContext, config, splitAssigner, getBoundedness());
  }

  @Override
  public SplitEnumerator<YashanDBSourceSplit, StreamPendingSplitsState> createEnumerator(
      SplitEnumeratorContext<YashanDBSourceSplit> splitEnumeratorContext) throws Exception {
    YashanDBSourceConfig config = configFactory.create(0);
    final SplitAssigner splitAssigner;
    if (!config.getStartupOptions().isStreamOnly()) {
      throw new FlinkRuntimeException("Failed to discover captured tables for enumerator");
    } else {
      splitAssigner = new StreamSplitAssigner(config, dialect);
    }
    return new YashanDBIncrementalSourceEnumerator(
        splitEnumeratorContext, config, splitAssigner, getBoundedness());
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

    YashanDBEmitRecorder<String> yashanDBEmitRecorder =
        new YashanDBEmitRecorder<>(new JsonYstreamDeserializationSchema());

    return new YashanDBSourceReader(
        elementsQueue,
        splitReaderSupplier,
        yashanDBEmitRecorder,
        sourceReaderContext.getConfiguration(),
        sourceReaderContext);
  }

  @Override
  public TypeInformation<T> getProducedType() {
    return deserializationSchema.getProducedType();
  }
}
