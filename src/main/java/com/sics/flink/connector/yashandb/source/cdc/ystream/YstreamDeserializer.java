package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.source.cdc.record.YstreamRecord;
import com.sics.ystream.deserializer.Deserializer;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;

public class YstreamDeserializer implements Deserializer<YstreamRecord> {
  private static final long serialVersionUID = 1L;

  public YstreamDeserializer() {}

  public YstreamRecord deserialize(YstreamLcrInterface lcr, TableMetadata tableMetadata)
      throws YstreamException {
    //        System.out.println(lcr);
    return new YstreamRecord(lcr, tableMetadata);
  }
}
