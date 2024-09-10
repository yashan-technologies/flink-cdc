package com.sics.flink.connector.yashandb.source.cdc.ystream;

import java.sql.SQLException;

@FunctionalInterface
public interface ValueConverter {
  Object convert(Object obj) throws SQLException;
}
