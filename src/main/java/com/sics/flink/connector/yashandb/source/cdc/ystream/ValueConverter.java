package com.sics.flink.connector.yashandb.source.cdc.ystream;

@FunctionalInterface
public interface ValueConverter {
  Object convert(Object obj);
}
