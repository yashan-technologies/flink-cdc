package com.sics.flink.connector.yashandb.converter;

import com.sics.flink.connector.yashandb.utils.DataUtils;
import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

public class DeserializationConverterFactory {
  protected static final String TIME_FORMAT = "yyyy-MM-dd HH:mm:ss";
  protected static DateTimeFormatter dateFormatter = DateTimeFormatter.ofPattern(TIME_FORMAT);
  protected static DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern(TIME_FORMAT);
  static final long MILLISECONDS_PER_SECOND = TimeUnit.SECONDS.toMillis(1);
  static final long NANOSECONDS_PER_MILLISECOND = TimeUnit.MILLISECONDS.toNanos(1);

  @FunctionalInterface
  public interface DeserializationRuntimeConverter extends Serializable {
    Object convert(Object dbzObj) throws Exception;
  }

  public static DeserializationRuntimeConverter[] createConverters(RowType physicalDataType) {
    int fieldCount = physicalDataType.getFieldCount();
    DeserializationRuntimeConverter[] converters = new DeserializationRuntimeConverter[fieldCount];
    for (int i = 0; i < fieldCount; i++) {
      converters[i] = createConverter(physicalDataType.getTypeAt(i));
    }
    return converters;
  }

  private static DeserializationRuntimeConverter createConverter(LogicalType type) {
    switch (type.getTypeRoot()) {
      case NULL:
        return new DeserializationRuntimeConverter() {

          private static final long serialVersionUID = 1L;

          @Override
          public Object convert(Object obj) {
            return null;
          }
        };
      case BOOLEAN:
        return createBooleanConverter();
      case TINYINT:
        return createByteConverter();
      case SMALLINT:
        return createShortConverter();
      case INTEGER:
        return createIntegerConverter();
      case INTERVAL_YEAR_MONTH:
        return convertIntervalYearToLong();
      case INTERVAL_DAY_TIME:
        return convertIntervalDayToLong();
      case BIGINT:
        return createLongConverter();
      case FLOAT:
        return createFloatConverter();
      case DECIMAL:
        return createDecimalConverter((DecimalType) type);
      case DOUBLE:
        return createDoubleConverter();
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return convertToLocalTimeZoneTimestamp();
      case VARCHAR:
      case CHAR:
        return createStringConverter();
      case DATE:
        return convertToDate();
      case VARBINARY:
      case BINARY:
        return convertBinary();
      case TIME_WITHOUT_TIME_ZONE:
        return convertToTime();
      case TIMESTAMP_WITHOUT_TIME_ZONE:
        return convertToTimestamp();
      default:
        // fallback to default converter
        throw new UnsupportedOperationException("No support data type: " + type);
    }
  }

  private static DeserializationRuntimeConverter convertToDate() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj instanceof Long) {
          return ((int) obj);
        } else if (obj instanceof Date) {
          return (int) ((Date) obj).getTime();
        } else if (obj instanceof Time) {
          return (int) ((Time) obj).getTime();
        } else if (obj instanceof Timestamp) {
          return (int) ((Timestamp) obj).getTime();
        } else if (obj instanceof Integer) {
          return obj;
        } else {
          return obj;
        }
      }
    };
  }

  private static DeserializationRuntimeConverter convertToTimestamp() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj instanceof Long) {
          return TimestampData.fromEpochMillis(LocalDate.ofEpochDay((Long) obj).toEpochDay());
        } else if (obj instanceof Time) {
          throw new IllegalArgumentException(
              "Unable to convert to long from a java.sql.Time value '" + obj + "'");
        } else if (obj instanceof Date) {
          // Eliminate the impact of time zones
          return TimestampData.fromTimestamp(new Timestamp(((Date) obj).getTime()));
        } else if (obj instanceof Timestamp) {
          return TimestampData.fromTimestamp((Timestamp) obj);
        } else if (obj instanceof LocalDateTime) {
          return TimestampData.fromLocalDateTime((LocalDateTime) obj);
        } else if (obj instanceof Instant) {
          return TimestampData.fromInstant((Instant) obj);
        } else if (obj instanceof Integer) {
          return TimestampData.fromEpochMillis((Integer) obj);
        } else {
          return obj;
        }
      }
    };
  }

  private static DeserializationRuntimeConverter convertToTime() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj instanceof Long) {
          return (int) ((long) obj / 1_000_000L);
        } else if (obj instanceof Time) {
          // snapshot and initial
          java.sql.Time time = (java.sql.Time) obj;
          long millis = (int) (time.getTime() % MILLISECONDS_PER_SECOND);
          int nanosOfSecond = (int) (millis * NANOSECONDS_PER_MILLISECOND);
          return LocalTime.of(time.getHours(), time.getMinutes(), time.getSeconds(), nanosOfSecond)
                  .toSecondOfDay()
              * 1000;
        } else {
          return obj;
        }
      }
    };
  }

  private static String formatTime(LocalTime localTime) {
    return localTime.format(timeFormatter);
  }

  private static DeserializationRuntimeConverter convertBinary() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) throws SQLException {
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
      }
    };
  }

  private static DeserializationRuntimeConverter convertIntervalYearToLong() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj instanceof Integer) {
          return ((Integer) obj).longValue();
        } else if (obj instanceof Long) {
          return obj;
        } else {
          return DataUtils.intervalYearToLong(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter convertIntervalDayToLong() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj instanceof Integer) {
          return ((Integer) obj).longValue();
        } else if (obj instanceof Long) {
          return obj;
        } else {
          return DataUtils.intervalDayToLong(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createBooleanConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Boolean) {
          return obj;
        } else if (obj instanceof Byte) {
          return (byte) obj != 0;
        } else if (obj instanceof Short) {
          return (short) obj != 0;
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).shortValue() != 0;
        } else {
          return Boolean.parseBoolean(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createStringConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) throws SQLException {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Clob) {
          return StringData.fromString(((Clob) obj).getSubString(1L, (int) ((Clob) obj).length()));
        }
        return StringData.fromString(obj.toString());
      }
    };
  }

  private static DeserializationRuntimeConverter createByteConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Byte) {
          return obj;
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).byteValue();
        } else {
          return Byte.parseByte(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createShortConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Byte) {
          return ((Byte) obj).shortValue();
        } else if (obj instanceof Short) {
          return obj;
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).shortValue();
        } else {
          return Short.parseShort(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createIntegerConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Integer) {
          return obj;
        } else if (obj instanceof Long) {
          return ((Long) obj).intValue();
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).intValue();
        } else {
          return Integer.parseInt(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createLongConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Integer) {
          return ((Integer) obj).longValue();
        } else if (obj instanceof Long) {
          return obj;
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).longValue();
        } else {
          return Long.parseLong(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createDecimalConverter(DecimalType decimalType) {
    final int precision = decimalType.getPrecision();
    final int scale = decimalType.getScale();
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        BigDecimal decimal;
        if (obj instanceof Float) {
          decimal = BigDecimal.valueOf(((Float) obj).doubleValue());
        } else if (obj instanceof Double) {
          decimal = BigDecimal.valueOf((Double) obj);
        } else if (obj instanceof BigDecimal) {
          decimal = (BigDecimal) obj;
        } else {
          decimal = new BigDecimal(obj.toString());
        }
        return DecimalData.fromBigDecimal(decimal, precision, scale);
      }
    };
  }

  private static DeserializationRuntimeConverter createFloatConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Float) {
          return obj;
        } else if (obj instanceof Double) {
          return ((Double) obj).floatValue();
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).floatValue();
        } else {
          return Float.parseFloat(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createDoubleConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof Float) {
          return ((Float) obj).doubleValue();
        } else if (obj instanceof Double) {
          return obj;
        } else if (obj instanceof BigDecimal) {
          return ((BigDecimal) obj).doubleValue();
        } else {
          return Double.parseDouble(obj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter convertToLocalTimeZoneTimestamp() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
        }
        if (obj instanceof String) {
          String str = (String) obj;
          // TIMESTAMP_LTZ type is encoded in string type
          Instant instant = Instant.parse(str);
          return TimestampData.fromInstant(instant);
        }
        throw new IllegalArgumentException(
            "Unable to convert to TimestampData from unexpected value '"
                + obj
                + "' of type "
                + obj.getClass().getName());
      }
    };
  }
}
