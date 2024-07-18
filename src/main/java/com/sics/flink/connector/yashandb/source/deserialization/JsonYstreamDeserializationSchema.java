package com.sics.flink.connector.yashandb.source.deserialization;

import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.util.Collector;

public class JsonYstreamDeserializationSchema implements YstreamDeserializationSchema<String> {
  @Override
  public void deserialize(YstreamLcrInterface lcr, Collector<String> out) throws Exception {
    //        System.out.println(lcr);
  }

  @Override
  public TypeInformation<String> getProducedType() {
    return BasicTypeInfo.STRING_TYPE_INFO;
  }

  @Override
  public String deserialize(YstreamLcrInterface ystreamLcrInterface, TableMetadata tableMetadata)
      throws YstreamException {
    System.out.println("record 接收");
    return "finish : " + ystreamLcrInterface.toString();
  }
}
