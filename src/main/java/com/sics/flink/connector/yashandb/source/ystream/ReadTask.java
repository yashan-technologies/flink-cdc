package com.sics.flink.connector.yashandb.source.ystream;

import com.sics.flink.connector.yashandb.source.reader.JdbcSourceFetchTaskContext;
import java.sql.SQLException;
import org.apache.flink.util.FlinkException;

public interface ReadTask {
  default void init() throws InterruptedException, SQLException, FlinkException {}

  void execute(JdbcSourceFetchTaskContext context) throws SQLException, InterruptedException;

  void close() throws SQLException;
}
