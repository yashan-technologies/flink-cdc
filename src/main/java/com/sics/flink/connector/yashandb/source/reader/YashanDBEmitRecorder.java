package com.sics.flink.connector.yashandb.source.reader;

import com.sics.flink.connector.yashandb.source.deserialization.YstreamDeserializationSchema;
import com.sics.flink.connector.yashandb.split.SourceRecord;
import com.sics.flink.connector.yashandb.split.SourceRecords;
import com.sics.flink.connector.yashandb.split.SourceSplitState;
import java.util.Iterator;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.runtime.operators.shipping.OutputCollector;
import org.apache.flink.util.Collector;
import org.apache.flink.util.FlinkException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBEmitRecorder<T> implements RecordEmitter<SourceRecords, T, SourceSplitState> {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBEmitRecorder.class);

  protected final OutputCollector<T> outputCollector;
  protected final YstreamDeserializationSchema<T> deserializationSchema;

  public YashanDBEmitRecorder(YstreamDeserializationSchema<T> deserializationSchema) {
    this.outputCollector = new OutputCollector<>();
    this.deserializationSchema = deserializationSchema;
  }

  @Override
  public void emitRecord(
      SourceRecords sourceRecords, SourceOutput<T> output, SourceSplitState splitState)
      throws Exception {
    final Iterator<SourceRecord> elementIterator = sourceRecords.iterator();
    while (elementIterator.hasNext()) {
      processElement(elementIterator.next(), output, splitState);
    }
  }

  protected void processElement(
      SourceRecord element, SourceOutput<T> output, SourceSplitState splitState) throws Exception {
    // 处理水位线
    // 处理增量DDL

    // 处理dataChangeEvent

    // 处理心跳超时event

    // 处理未知event
    if (isDataChangeRecord(element)) {
      // 更新SourceSplitState状态

      // 指标汇报

      // 提交数据
      emitElement(element, output);
    } else {
      // unknown element
      LOG.info("Meet unknown element {} for splitState = {}, just skip.", element, splitState);
      throw new FlinkException("not support event" + element);
    }
  }

  public static boolean isDataChangeRecord(SourceRecord record) {
    return record.isDataChangeEvent();
  }

  protected void emitElement(SourceRecord element, SourceOutput<T> output) throws Exception {
    outputCollector.output = output;
    // 提取当前信息的时间戳
    T deserialize =
        deserializationSchema.deserialize(element.getYstreamLcr(), element.getTableMetadata());
    output.collect(deserialize);
  }

  private static class OutputCollector<T> implements Collector<T> {
    private SourceOutput<T> output;
    private Long currentMessageTimestamp;

    @Override
    public void collect(T record) {
      if (currentMessageTimestamp != null && currentMessageTimestamp > 0) {
        // Only binlog event contains a valid timestamp. We use the output with timestamp to
        // report the event time and let the source operator to report
        // "currentEmitEventTimeLag" correctly.
        output.collect(record, currentMessageTimestamp);
      } else {
        // Records in snapshot mode have a zero timestamp in the message. We use the output
        // without timestamp to collect the record. Metric "currentEmitEventTimeLag" will
        // not be updated in the source operator in this case.
        output.collect(record);
      }
    }

    @Override
    public void close() {
      // do nothing
    }
  }
}
