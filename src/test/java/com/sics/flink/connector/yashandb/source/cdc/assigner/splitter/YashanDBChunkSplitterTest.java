package com.sics.flink.connector.yashandb.source.cdc.assigner.splitter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import com.sics.flink.connector.yashandb.config.Configuration;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
// import org.junit.runner.RunWith;
// import org.powermock.core.classloader.annotations.PrepareForTest;
// import org.powermock.modules.junit4.PowerMockRunner;

// import static org.powermock.api.mockito.PowerMockito.mockStatic;
// import static org.powermock.api.mockito.PowerMockito.when;
//
// @RunWith(PowerMockRunner.class)
// @PrepareForTest(YashanDBQueryUtils.class)
public class YashanDBChunkSplitterTest {
  private static final TableId INT_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "INT_SPLIT_TAB");
  private static final TableId NUMBER_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "NUMBER_SPLIT_TAB");
  private static final TableId DOUBLE_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "DOUBLE_SPLIT_TAB");
  private static final TableId NOT_VALUE_SPLIT_TAB =
      new TableId(Configuration.yashandbUsername, "NOT_VALUE_SPLIT_TAB");

  @BeforeAll
  public static void setUp() {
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

      statement.execute(
          "create table "
              + NUMBER_SPLIT_TAB.getTable()
              + "(ID NUMBER primary key, STR VARCHAR(20))");
      PreparedStatement preparedStatement1 =
          connection.prepareStatement(
              "INSERT INTO " + NUMBER_SPLIT_TAB.getTable() + " values(?,?)");
      for (int i = 0; i < 10; i++) {
        preparedStatement1.setInt(1, i);
        preparedStatement1.setString(2, String.valueOf(i));
        preparedStatement1.addBatch();
      }
      preparedStatement1.executeBatch();
      connection.commit();

      statement.execute(
          "create table "
              + DOUBLE_SPLIT_TAB.getTable()
              + "(ID double primary key, STR VARCHAR(20))");
      PreparedStatement preparedStatement2 =
          connection.prepareStatement(
              "INSERT INTO " + DOUBLE_SPLIT_TAB.getTable() + " values(?,?)");
      for (int i = 0; i < 10; i++) {
        preparedStatement2.setInt(1, i);
        preparedStatement2.setString(2, String.valueOf(i));
        preparedStatement2.addBatch();
      }
      preparedStatement2.executeBatch();
      connection.commit();

      statement.execute(
          "create table "
              + NOT_VALUE_SPLIT_TAB.getTable()
              + "(ID INT primary key, STR VARCHAR(20))");
    } catch (SQLException e) {
      e.printStackTrace();
    }
  }

  @Test
  void generateSplit() throws SQLException {
    YashanDBSourceConfigFactory configFactory = new YashanDBSourceConfigFactory();
    configFactory
        .hostname(Configuration.yashandbHostname)
        .port(Integer.parseInt(Configuration.yashandbPort))
        .username(Configuration.yashandbUsername)
        .password(Configuration.yashandbPassword)
        .splitSize(2);
    YashanDBSourceConfig sourceConfig = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter = new YashanDBChunkSplitter(sourceConfig);
    List<YashanDBSnapshotSplit> snapshotSplits = chunkSplitter.generateSplit(INT_SPLIT_TAB);
    Assertions.assertEquals(9, snapshotSplits.size());

    configFactory.splitSize(4);
    YashanDBSourceConfig sourceConfig2 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter2 = new YashanDBChunkSplitter(sourceConfig2);
    List<YashanDBSnapshotSplit> snapshotSplits2 = chunkSplitter2.generateSplit(INT_SPLIT_TAB);
    Assertions.assertEquals(3, snapshotSplits2.size());

    configFactory.chunkKeyColumn("ID");
    YashanDBSourceConfig sourceConfig3 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter3 = new YashanDBChunkSplitter(sourceConfig3);
    List<YashanDBSnapshotSplit> snapshotSplits3 = chunkSplitter3.generateSplit(INT_SPLIT_TAB);
    Assertions.assertEquals(3, snapshotSplits3.size());

    configFactory.chunkKeyColumn("ID");
    YashanDBSourceConfig sourceConfig4 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter4 = new YashanDBChunkSplitter(sourceConfig4);
    List<YashanDBSnapshotSplit> snapshotSplits4 = chunkSplitter4.generateSplit(NUMBER_SPLIT_TAB);
    Assertions.assertEquals(3, snapshotSplits4.size());

    configFactory.chunkKeyColumn("ID");
    YashanDBSourceConfig sourceConfig5 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter5 = new YashanDBChunkSplitter(sourceConfig5);
    List<YashanDBSnapshotSplit> snapshotSplits5 = chunkSplitter5.generateSplit(DOUBLE_SPLIT_TAB);
    Assertions.assertEquals(3, snapshotSplits5.size());

    configFactory.chunkKeyColumn("ID");
    MockedStatic<YashanDBQueryUtils> yashanDBQueryUtilsMockedStatic =
        mockStatic(YashanDBQueryUtils.class);
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryRowNum(any(), any()))
        .thenReturn(10L);
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryTableSchema(any(), any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.createConnecion(any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryTablePrimary(any(), any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryMinMax(any(), any(), any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryMin(any(), any(), any(), any()))
        .thenCallRealMethod();
    //
    // yashanDBQueryUtilsMockedStatic.when(()->YashanDBQueryUtils.queryNextChunkMax(any(),any(),any(),any(),any())).thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryTableFromSchema(any(), any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic.when(() -> YashanDBQueryUtils.quote(any())).thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.quoteSchemaAndTable(any()))
        .thenCallRealMethod();
    yashanDBQueryUtilsMockedStatic
        .when(() -> YashanDBQueryUtils.queryOldTransactionStartScn(any()))
        .thenCallRealMethod();
    configFactory.chunkKeyColumn("ID");
    YashanDBSourceConfig sourceConfig7 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter7 = new YashanDBChunkSplitter(sourceConfig7);
    List<YashanDBSnapshotSplit> snapshotSplits7 = chunkSplitter7.generateSplit(INT_SPLIT_TAB);
    Assertions.assertEquals(3, snapshotSplits7.size());

    configFactory.chunkKeyColumn(null);
    configFactory.splitSize(20);
    YashanDBSourceConfig sourceConfig8 = configFactory.create(0);
    YashanDBChunkSplitter chunkSplitter8 = new YashanDBChunkSplitter(sourceConfig8);
    List<YashanDBSnapshotSplit> snapshotSplits8 = chunkSplitter8.generateSplit(INT_SPLIT_TAB);
    Assertions.assertEquals(1, snapshotSplits8.size());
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
      try {
        statement.execute("drop table " + NUMBER_SPLIT_TAB.getTable());
      } catch (SQLException e) {

      }
      try {
        statement.execute("drop table " + DOUBLE_SPLIT_TAB.getTable());
      } catch (SQLException e) {
      }

      try {
        statement.execute("drop table " + NOT_VALUE_SPLIT_TAB.getTable());
      } catch (SQLException e) {
      }
    }
  }
}
