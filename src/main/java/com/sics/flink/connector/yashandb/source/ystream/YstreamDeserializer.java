package com.sics.flink.connector.yashandb.source.ystream;

import com.sics.flink.connector.yashandb.split.SourceRecord;
import com.sics.ystream.deserializer.Deserializer;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.YstreamLcrInterface;

public class YstreamDeserializer implements Deserializer<SourceRecord> {
  private static final long serialVersionUID = 1L;

  public YstreamDeserializer() {}

  public SourceRecord deserialize(YstreamLcrInterface lcr, TableMetadata tableMetadata)
      throws YstreamException {
    //        System.out.println(lcr);
    return new SourceRecord(lcr, tableMetadata);
  }
}
