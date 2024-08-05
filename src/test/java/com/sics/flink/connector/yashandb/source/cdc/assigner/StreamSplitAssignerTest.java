package com.sics.flink.connector.yashandb.source.cdc.assigner;

import static org.junit.jupiter.api.Assertions.*;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class StreamSplitAssignerTest {
  private static final TableId INT_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "INT_SPLIT_TAB");
  private static StreamSplitAssigner streamSplitAssigner;
  private YashanDBStreamSplit streamSplit;

  @BeforeAll
  public static void setUp() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      statement.execute(
          "create table " + INT_SPLIT_TAB.getTable() + "(ID INT primary key, STR VARCHAR(20))");
      PreparedStatement preparedStatement =
          connection.prepareStatement("INSERT INTO " + INT_SPLIT_TAB.getTable() + " values(?,?)");
      for (int i = 0; i < 10; i++) {
        preparedStatement.setInt(1, i);
        preparedStatement.setString(2, String.valueOf(i));
        preparedStatement.addBatch();
      }
      preparedStatement.executeBatch();
      connection.commit();
      YashanDBSourceConfigFactory configFactory = new YashanDBSourceConfigFactory();
      configFactory
          .hostname(Configuration.yashandbHostname)
          .port(Integer.parseInt(Configuration.yashandbPort))
          .username(Configuration.yashandbUsername)
          .password(Configuration.yashandbPassword)
          .startupOptions(StartupOptions.latest())
          .splitSize(2);
      YashanDBSourceConfig sourceConfig = configFactory.create(0);
      streamSplitAssigner = new StreamSplitAssigner(sourceConfig);
    }
  }

  @Test
  void testStreamSplitAssigner() {
    streamSplitAssigner.open();
    Assertions.assertFalse(streamSplitAssigner.noMoreSplits());
    Optional<SourceSplitBase> assignerNext = streamSplitAssigner.getNext();
    Assertions.assertTrue(assignerNext.isPresent());
    streamSplit = assignerNext.get().asStreamSplit();
    AssignerStatus assignerStatus = streamSplitAssigner.getAssignerStatus();
    streamSplitAssigner.getFinishedSplit();
    streamSplitAssigner.waitingForFinishedSplits();
    streamSplitAssigner.onFinishedSplits(new HashMap<>());
    streamSplitAssigner.notifyCheckpointComplete(10000L);
    streamSplitAssigner.onStreamSplitUpdated();
    Assertions.assertTrue(streamSplitAssigner.noMoreSplits());
    streamSplitAssigner.addSplits(Collections.singletonList(streamSplit));
  }

  @AfterAll
  public static void tearDown() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection(
            Configuration.yashandbUrl,
            Configuration.yashandbUsername,
            Configuration.yashandbPassword)) {
      connection.setAutoCommit(false);
      Statement statement = connection.createStatement();
      try {
        statement.execute("drop table " + INT_SPLIT_TAB.getTable());
      } catch (SQLException e) {

      }
    }
    streamSplitAssigner.close();
  }
}
