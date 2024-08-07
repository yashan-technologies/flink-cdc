package com.sics.flink.connector.yashandb.source.cdc.assigner.splitter;

import static com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils.queryMinMax;
import static java.math.BigDecimal.ROUND_CEILING;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.utils.ChunkUtils;
import com.sics.flink.connector.yashandb.utils.YashanDBQueryUtils;
import com.yashandb.jdbc.YasRowID;
import com.yashandb.jdbc.YasTypes;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBChunkSplitter {
  private static final Logger LOG = LoggerFactory.getLogger(YashanDBChunkSplitter.class);

  private final YashanDBSourceConfig config;

  public YashanDBChunkSplitter(YashanDBSourceConfig config) {
    this.config = config;
  }

  private List<ChunkRange> splitUnevenlySizedChunksForRowId(
      Connection connection, TableId tableId, String colName, Object min, Object max, int chunksize)
      throws SQLException {
    LOG.info("Use unevenly-sized chunks for table {}, the chunk size is {}", tableId, chunksize);
    final List<ChunkRange> splits = new ArrayList<>();
    Object chunkStart = null;
    Object chunkEnd = nextChunkEnd(connection, min, tableId, colName, max, chunksize);

    while (chunkEnd != null && isChunkEndLeMax(chunkEnd, max)) {
      // we start from [null, min + chunk_size) and avoid [null, min)
      splits.add(
          new ChunkRange(chunkStart != null ? chunkStart.toString() : null, chunkEnd.toString()));
      chunkStart = chunkEnd;
      chunkEnd = nextChunkEnd(connection, chunkEnd, tableId, colName, max, chunksize);
    }
    // add the ending split
    splits.add(new ChunkRange(chunkStart != null ? chunkStart.toString() : null, null));
    return splits;
  }

  private List<ChunkRange> splitUnevenlySizedChunks(
      Connection connection, TableId tableId, String colName, Object min, Object max, int chunksize)
      throws SQLException {
    LOG.info("Use unevenly-sized chunks for table {}, the chunk size is {}", tableId, chunksize);
    final List<ChunkRange> splits = new ArrayList<>();
    Object chunkStart = null;
    Object chunkEnd = nextChunkEnd(connection, min, tableId, colName, max, chunksize);

    while (chunkEnd != null && isChunkEndLeMax(chunkEnd, max)) {
      // we start from [null, min + chunk_size) and avoid [null, min)
      splits.add(new ChunkRange(chunkStart, chunkEnd));
      chunkStart = chunkEnd;
      chunkEnd = nextChunkEnd(connection, chunkEnd, tableId, colName, max, chunksize);
    }
    // add the ending split
    splits.add(new ChunkRange(chunkStart, null));
    return splits;
  }

  private Object nextChunkEnd(
      Connection jdbc,
      Object previousChunkEnd,
      TableId tableId,
      String splitColumnName,
      Object max,
      int chunkSize)
      throws SQLException {
    // chunk end might be null when max values are removed
    Object chunkEnd =
        queryNextChunkMax(jdbc, tableId, splitColumnName, chunkSize, previousChunkEnd);
    if (Objects.equals(previousChunkEnd, chunkEnd)) {
      // we don't allow equal chunk start and end,
      // should query the next one larger than chunkEnd
      chunkEnd = YashanDBQueryUtils.queryMin(jdbc, tableId, splitColumnName, chunkEnd);
    }

    if (isChunkEndGeMax(chunkEnd, max)) {
      return null;
    } else {
      return chunkEnd;
    }
  }

  private boolean isChunkEndGeMax(Object chunkEnd, Object max) {
    boolean chunkEndMaxCompare;
    if (chunkEnd != null) {
      if (chunkEnd instanceof YasRowID) {
        chunkEndMaxCompare = chunkEnd.toString().compareTo(max.toString()) >= 0;
      } else {
        Comparable<Object> c1 = (Comparable<Object>) chunkEnd;
        Comparable<Object> c2 = (Comparable<Object>) max;
        chunkEndMaxCompare = c1.compareTo(c2) >= 0;
      }
    } else {
      chunkEndMaxCompare = false;
    }
    return chunkEndMaxCompare;
  }

  private boolean isChunkEndLeMax(Object chunkEnd, Object max) {
    boolean chunkEndMaxCompare;
    if (chunkEnd != null) {
      if (chunkEnd instanceof YasRowID) {
        chunkEndMaxCompare = chunkEnd.toString().compareTo(max.toString()) <= 0;
      } else {
        Comparable<Object> c1 = (Comparable<Object>) chunkEnd;
        Comparable<Object> c2 = (Comparable<Object>) max;
        chunkEndMaxCompare = c1.compareTo(c2) <= 0;
      }
    } else {
      chunkEndMaxCompare = false;
    }
    return chunkEndMaxCompare;
  }

  private Object queryNextChunkMax(
      Connection jdbc, TableId tableId, String columnName, int chunkSize, Object includedLowerBound)
      throws SQLException {
    return YashanDBQueryUtils.queryNextChunkMax(
        jdbc, tableId, columnName, chunkSize, includedLowerBound);
  }

  private List<ChunkRange> splitTableIntoChunks(
      Connection connection, TableId tableId, TableColumn tableColumn) throws SQLException {
    final String splitColumnName = tableColumn.getColName();
    final Object[] minMax = queryMinMax(connection, tableId, splitColumnName);
    final Object min = minMax[0];
    final Object max = minMax[1];
    if (min == null || max == null || min.equals(max)) {
      // empty table, or only one row, return full table scan as a chunk
      return Collections.singletonList(new ChunkRange(null, null));
    }

    final int chunkSize = config.getSplitSize();
    final double distributionFactorUpper = config.getDistributionFactorUpper();
    final double distributionFactorLower = config.getDistributionFactorLower();

    // use ROWID get splitUnevenlySizedChunks by default
    if (splitColumnName.equals("ROWID")) {
      return splitUnevenlySizedChunksForRowId(
          connection, tableId, splitColumnName, min, max, chunkSize);
    }

    if (isSplitColumn(tableColumn)) {
      long approximateRowCnt = YashanDBQueryUtils.queryRowNum(connection, tableId);
      // factor = (max - min + 1) / rowCount
      double distributionFactor = calculateDistributionFactor(tableId, min, max, approximateRowCnt);

      // 0.05 ~ 1000
      boolean dataIsEvenlyDistributed =
          doubleCompare(distributionFactor, distributionFactorLower) >= 0
              && doubleCompare(distributionFactor, distributionFactorUpper) <= 0;

      if (dataIsEvenlyDistributed) {
        // the minimum dynamic chunk size is at least 1
        final int dynamicChunkSize = Math.max((int) (distributionFactor * chunkSize), 1);
        return splitEvenlySizedChunks(tableId, min, max, approximateRowCnt, dynamicChunkSize);
      } else {
        return splitUnevenlySizedChunks(connection, tableId, splitColumnName, min, max, chunkSize);
      }
    } else {
      return splitUnevenlySizedChunks(connection, tableId, splitColumnName, min, max, chunkSize);
    }
  }

  private List<ChunkRange> splitEvenlySizedChunks(
      TableId tableId, Object min, Object max, long approximateRowCnt, int chunkSize) {
    LOG.info(
        "Use evenly-sized chunk optimization for table {}, the approximate row count is {}, the chunk size is {}",
        tableId,
        approximateRowCnt,
        chunkSize);
    if (approximateRowCnt <= chunkSize) {
      // there is no more than one chunk, return full table as a chunk
      return Collections.singletonList(new ChunkRange(null, null));
    }

    final List<ChunkRange> splits = new ArrayList<>();
    Object chunkStart = null;
    Object chunkEnd = plus(min, chunkSize);
    while (compare(chunkEnd, max) <= 0) {
      splits.add(new ChunkRange(chunkStart, chunkEnd));
      chunkStart = chunkEnd;
      chunkEnd = plus(chunkEnd, chunkSize);
    }
    // add the ending split
    splits.add(new ChunkRange(chunkStart, null));
    return splits;
  }

  private static int doubleCompare(double arg1, double arg2) {
    BigDecimal bigDecimal1 = BigDecimal.valueOf(arg1);
    BigDecimal bigDecimal2 = BigDecimal.valueOf(arg2);
    return bigDecimal1.compareTo(bigDecimal2);
  }

  private int compare(Object a, Object b) {
    if (a == b) {
      return 0;
    } else if (a == null) {
      return -1;
    } else {
      if (a instanceof YasRowID) {
        return a.toString().compareTo(b.toString());
      } else {
        Comparable<Object> c1 = (Comparable<Object>) a;
        Comparable<Object> c2 = (Comparable<Object>) b;
        return c1.compareTo(c2);
      }
    }
  }

  private boolean isSplitColumn(TableColumn tableColumn) {
    return tableColumn.getColType() == YasTypes.BIGINT
        || tableColumn.getColType() == YasTypes.DECIMAL
        || tableColumn.getColType() == YasTypes.INTEGER;
  }

  private double calculateDistributionFactor(
      TableId tableId, Object min, Object max, long approximateRowCnt) {

    if (!min.getClass().equals(max.getClass())) {
      throw new IllegalStateException(
          String.format(
              "Unsupported operation type, the MIN value type %s is different with MAX value type %s.",
              min.getClass().getSimpleName(), max.getClass().getSimpleName()));
    }
    if (approximateRowCnt == 0) {
      return Double.MAX_VALUE;
    }
    BigDecimal difference = minus(max, min);
    // factor = (max - min + 1) / rowCount
    final BigDecimal subRowCnt = difference.add(BigDecimal.valueOf(1));
    double distributionFactor =
        subRowCnt.divide(new BigDecimal(approximateRowCnt), 4, ROUND_CEILING).doubleValue();
    LOG.info(
        "The distribution factor of table {} is {} according to the min split key {}, max split key {} and approximate row count {}",
        tableId,
        distributionFactor,
        min,
        max,
        approximateRowCnt);
    return distributionFactor;
  }

  private static Object plus(Object number, int augend) throws ArithmeticException {
    if (number instanceof Integer) {
      return Math.addExact((Integer) number, augend);
    } else if (number instanceof Long) {
      return Math.addExact((Long) number, augend);
    } else if (number instanceof BigInteger) {
      return ((BigInteger) number).add(BigInteger.valueOf(augend));
    } else if (number instanceof BigDecimal) {
      return ((BigDecimal) number).add(BigDecimal.valueOf(augend));
    } else {
      throw new UnsupportedOperationException(
          String.format(
              "Unsupported type %s for numeric plus.", number.getClass().getSimpleName()));
    }
  }

  private static BigDecimal minus(Object minuend, Object subtrahend) {
    if (!minuend.getClass().equals(subtrahend.getClass())) {
      throw new IllegalStateException(
          String.format(
              "Unsupported operand type, the minuend type %s is different with subtrahend type %s.",
              minuend.getClass().getSimpleName(), subtrahend.getClass().getSimpleName()));
    }
    if (minuend instanceof Integer) {
      return BigDecimal.valueOf((int) minuend).subtract(BigDecimal.valueOf((int) subtrahend));
    } else if (minuend instanceof Long) {
      return BigDecimal.valueOf((long) minuend).subtract(BigDecimal.valueOf((long) subtrahend));
    } else if (minuend instanceof BigInteger) {
      return new BigDecimal(((BigInteger) minuend).subtract((BigInteger) subtrahend).toString());
    } else if (minuend instanceof BigDecimal) {
      return ((BigDecimal) minuend).subtract((BigDecimal) subtrahend);
    } else {
      throw new UnsupportedOperationException(
          String.format(
              "Unsupported type %s for numeric minus.", minuend.getClass().getSimpleName()));
    }
  }

  public List<YashanDBSnapshotSplit> generateSplit(TableId tableId) {
    try (Connection jdbc = YashanDBQueryUtils.createConnecion(config)) {

      LOG.info("Start splitting table {} into chunks...", tableId);
      long start = System.currentTimeMillis();

      TableSchema tableSchema = YashanDBQueryUtils.queryTableSchema(jdbc, tableId);
      List<String> primaryKeys = YashanDBQueryUtils.queryTablePrimary(jdbc, tableId);
      tableSchema.setPrimaryColumns(primaryKeys);
      TableColumn splitColumn =
          ChunkUtils.getChunkKeyColumn(tableSchema, config.getChunkKeyColumn());
      final List<ChunkRange> chunks;
      try {
        chunks = splitTableIntoChunks(jdbc, tableId, splitColumn);
      } catch (SQLException e) {
        throw new FlinkRuntimeException("Failed to split chunks for table " + tableId, e);
      }

      // convert chunks into splits
      List<YashanDBSnapshotSplit> splits = new ArrayList<>();
      for (int i = 0; i < chunks.size(); i++) {
        ChunkRange chunk = chunks.get(i);
        YashanDBSnapshotSplit split =
            new YashanDBSnapshotSplit(
                tableId,
                String.valueOf(i),
                splitColumn,
                chunk.getChunkStart(),
                chunk.getChunkEnd(),
                tableSchema);
        splits.add(split);
      }

      long end = System.currentTimeMillis();
      LOG.info(
          "Split table {} into {} chunks, time cost: {}ms.", tableId, splits.size(), end - start);
      return splits;
    } catch (Exception e) {
      throw new FlinkRuntimeException(
          String.format("Generate Splits for table %s error", tableId), e);
    }
  }
}
