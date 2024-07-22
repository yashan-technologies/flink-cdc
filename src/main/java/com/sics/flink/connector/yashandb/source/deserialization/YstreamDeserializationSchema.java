package com.sics.flink.connector.yashandb.source.deserialization;

import com.sics.flink.connector.yashandb.split.SourceRecord;
import com.sics.ystream.deserializer.Deserializer;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.util.Collector;

@PublicEvolving
public interface YstreamDeserializationSchema<T> extends Deserializer<T>, ResultTypeQueryable<T> {

  /** 序列化ystream 数据并发送 */
  void deserialize(SourceRecord record, Collector<T> out)
      throws Exception;

  /**
   * Gets the data type (as a {@link TypeInformation}) produced by this function or input format.
   *
   * @return The data type produced by this function or input format.
   */
  TypeInformation<T> getProducedType();
}
