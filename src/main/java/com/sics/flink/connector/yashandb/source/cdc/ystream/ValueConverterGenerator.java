package com.sics.flink.connector.yashandb.source.cdc.ystream;

import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.utils.DataUtils;
import com.yashandb.jdbc.YasTypes;
import java.sql.Blob;
import java.sql.Clob;
import java.util.List;
import org.apache.flink.table.data.StringData;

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
      case YasTypes.BLOB:
        return (Object obj) -> {
          if (obj == null) {
            return null;
          }
          if (obj instanceof byte[]) {
            return obj;
          } else if (obj instanceof Blob) {
            return ((Blob) obj).getBytes(1L, (int) ((Blob) obj).length());
          } else {
            return obj.toString().getBytes();
          }
        };
      case YasTypes.CLOB:
      case YasTypes.NCLOB:
        return (Object obj) -> {
          if (obj == null) {
            return null;
          }
          if (obj instanceof Clob) {
            return StringData.fromString(
                ((Clob) obj).getSubString(1L, (int) ((Clob) obj).length()));
          }
          return StringData.fromString(obj.toString());
        };
      default:
        return (Object obj) -> obj;
    }
  }
}
