package com.sics.flink.connector.yashandb.converter;

import com.sics.flink.connector.yashandb.utils.DataUtils;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

public class DeserializationConverterFactory {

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
        return createStringConverter();
      default:
        // fallback to default converter
        throw new UnsupportedOperationException("No support data type: " + type);
    }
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
      public Object convert(Object obj) {
        if (obj == null) {
          return null;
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
