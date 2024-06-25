package com.sics.flink.connector.yashandb.utils;

import com.yashandb.jdbc.YasStatement;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StatementUtils {
  private static final Logger LOG = LoggerFactory.getLogger(StatementUtils.class);

  private StatementUtils() {}

  public static void setBatchError(PreparedStatement preparedStatement, boolean isBatchError)
      throws SQLException {
    if (preparedStatement instanceof YasStatement) {
      ((YasStatement) preparedStatement).setIsBatchError(isBatchError);
    }
  }

  public static void dealWithFailedRecord(int bufferSize, PreparedStatement statement) {
    if (statement instanceof YasStatement) {
      YasStatement yasStatement = (YasStatement) statement;
      String msg;
      for (int i = 0; i < bufferSize; i++) {
        if ((msg = yasStatement.getBatchError(i)) != null) {
          LOG.error("batch error: {}", msg);
          RuntimeException runtimeException = new RuntimeException("batch error: " + msg);
          throw runtimeException;
        }
      }
    }
  }
}
