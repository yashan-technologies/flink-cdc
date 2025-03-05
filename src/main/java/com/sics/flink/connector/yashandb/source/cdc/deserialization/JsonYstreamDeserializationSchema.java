package com.sics.flink.connector.yashandb.source.cdc.deserialization;

import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.flink.connector.yashandb.utils.JsonUtils;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.Collector;

public class JsonYstreamDeserializationSchema implements YstreamDeserializationSchema<String> {
  private final ObjectMapper mapper = new ObjectMapper();

  @Override
  public void deserialize(SourceRecord record, Collector<String> out) throws Exception {
    out.collect(JsonUtils.toJson(record));
  }

  @Override
  public TypeInformation<String> getProducedType() {
    return BasicTypeInfo.STRING_TYPE_INFO;
  }
}
