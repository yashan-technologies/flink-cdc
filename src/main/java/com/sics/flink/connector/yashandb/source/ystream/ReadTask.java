package com.sics.flink.connector.yashandb.source.ystream;

import com.sics.flink.connector.yashandb.source.reader.JdbcSourceFetchTaskContext;
import java.sql.SQLException;

public interface ReadTask {
  default void init() throws InterruptedException, SQLException {}

  void execute(JdbcSourceFetchTaskContext context) throws SQLException;

  void close() throws SQLException;
}
