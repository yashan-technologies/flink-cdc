package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.utils.DataUtils;
import com.yashandb.jdbc.YasTypes;
import java.util.List;

public class ValueConverterGenerator {

  private ValueConverterGenerator() {}

  public static ValueConverter[] createConverters(List<TableColumn> columnList) {
    int size = columnList.size();
    ValueConverter[] valueConverters = new ValueConverter[size];

    for (int i = 0; i < size; i++) {
      valueConverters[i] = createConverter(columnList.get(i));
    }
    return valueConverters;
  }

  public static ValueConverter createConverter(TableColumn column) {
    switch (column.getColType()) {
      case YasTypes.DS_INTERVAL:
        return (Object obj) -> {
          if (obj == null) {
            return null;
          } else {
            return DataUtils.intervalDayToLong((String) obj);
          }
        };
      case YasTypes.YM_INTERVAL:
        return (Object obj) -> {
          if (obj == null) {
            return null;
          } else {
            return DataUtils.intervalYearToLong((String) obj);
          }
        };
      default:
        return (Object obj) -> obj;
    }
  }
}
