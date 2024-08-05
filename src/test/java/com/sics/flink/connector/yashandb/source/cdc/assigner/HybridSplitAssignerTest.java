package com.sics.flink.connector.yashandb.source.cdc.assigner;

import static org.junit.jupiter.api.Assertions.*;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.HybridPendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.assigner.state.PendingSplitsState;
import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HybridSplitAssignerTest {
  private static final TableId INT_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "INT_SPLIT_TAB");
  private static HybridSplitAssigner hybridSplitAssigner;
  private SourceSplitBase sourceSplitBase;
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
          .splitSize(2);
      YashanDBSourceConfig sourceConfig = configFactory.create(0);
      hybridSplitAssigner = new HybridSplitAssigner(sourceConfig, 1);
    }
  }

  @Test
  void testHybridSplitAssigner() throws SQLException {
    Throwable throwable = null;
    try {
      hybridSplitAssigner.open();
    } catch (Exception e) {
      throwable = e;
    }
    Assertions.assertNotNull(throwable);
    Assertions.assertEquals("schema and table list is null", throwable.getMessage());

    YashanDBSourceConfigFactory configFactory = new YashanDBSourceConfigFactory();
    configFactory
        .hostname(Configuration.yashandbHostname)
        .port(Integer.parseInt(Configuration.yashandbPort))
        .username(Configuration.yashandbUsername)
        .password(Configuration.yashandbPassword)
        .tableList(Configuration.yashandbUsername + "." + INT_SPLIT_TAB.getTable())
        .splitSize(2);
    YashanDBSourceConfig sourceConfig = configFactory.create(0);
    hybridSplitAssigner = new HybridSplitAssigner(sourceConfig, 1);
    hybridSplitAssigner.open();
    Optional<SourceSplitBase> assignerNext = hybridSplitAssigner.getNext();
    assignerNext.ifPresent(splitBase -> sourceSplitBase = splitBase);
    Assertions.assertNotNull(sourceSplitBase);
    Map<String, YashanDBSnapshotSplit> stringYashanDBSnapshotSplitMap = new HashMap<>();
    stringYashanDBSnapshotSplitMap.put(String.valueOf(0), (YashanDBSnapshotSplit) sourceSplitBase);
    hybridSplitAssigner.onFinishedSplits(stringYashanDBSnapshotSplitMap);
    Throwable throwable1 = null;
    List<YashanDBSnapshotSplit> finishedSplit;
    try {
      finishedSplit = hybridSplitAssigner.getFinishedSplit();
    } catch (Exception e) {
      throwable1 = e;
    }
    Assertions.assertNotNull(throwable1);
    Assertions.assertEquals(
        "The assigner is not ready to offer finished split information, this should not be called",
        throwable1.getMessage());

    boolean waitingForFinishedSplits = hybridSplitAssigner.waitingForFinishedSplits();
    Assertions.assertEquals(true, waitingForFinishedSplits);

    boolean moreSplits = hybridSplitAssigner.noMoreSplits();
    Assertions.assertEquals(false, moreSplits);
    for (int i = 0; i < 8; i++) {
      Optional<SourceSplitBase> next = hybridSplitAssigner.getNext();
      stringYashanDBSnapshotSplitMap.put(String.valueOf(i + 1), (YashanDBSnapshotSplit) next.get());
    }
    hybridSplitAssigner.onFinishedSplits(stringYashanDBSnapshotSplitMap);
    Optional<SourceSplitBase> next = hybridSplitAssigner.getNext();
    moreSplits = hybridSplitAssigner.noMoreSplits();
    Assertions.assertEquals(true, moreSplits);

    finishedSplit = hybridSplitAssigner.getFinishedSplit();
    Assertions.assertEquals(9, finishedSplit.size());
    PendingSplitsState pendingSplitsState = hybridSplitAssigner.snapshotState(10000L);
    streamSplit = hybridSplitAssigner.createStreamSplit();
    hybridSplitAssigner.notifyCheckpointComplete(10000L);
    Optional<SourceSplitBase> next1 = hybridSplitAssigner.getNext();
    Assertions.assertFalse(next1.isPresent());
    hybridSplitAssigner.addSplits(Arrays.asList(sourceSplitBase));
    hybridSplitAssigner.addSplits(Arrays.asList(streamSplit));
    Throwable throwable2 = null;
    try {
      hybridSplitAssigner.onStreamSplitUpdated();
    } catch (Exception e) {
      throwable2 = e;
    }

    Assertions.assertNotNull(throwable2);
    Assertions.assertEquals(
        "Invalid call, assigner under INITIAL_ASSIGNING_FINISHED state can not call onStreamSplitUpdated()",
        throwable2.getMessage());
    hybridSplitAssigner.getAssignerStatus().getNextStatus();
    new HybridSplitAssigner(sourceConfig, 1, (HybridPendingSplitsState) pendingSplitsState);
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
    hybridSplitAssigner.close();
  }
}
