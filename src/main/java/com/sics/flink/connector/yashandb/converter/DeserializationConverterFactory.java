package com.sics.flink.connector.yashandb.converter;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import org.apache.flink.table.data.TimestampData;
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
      converters[i] = createNumericConverter(physicalDataType.getTypeAt(i));
    }
    return converters;
  }

  private static DeserializationRuntimeConverter createNumericConverter(LogicalType type) {
    switch (type.getTypeRoot()) {
      case BOOLEAN:
        return createBooleanConverter();
      case TINYINT:
        return createByteConverter();
      case SMALLINT:
        return createShortConverter();
      case INTEGER:
        return createIntegerConverter();
      case BIGINT:
        return createLongConverter();
      case FLOAT:
        return createFloatConverter();
      case DOUBLE:
        return createDoubleConverter();
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return convertToLocalTimeZoneTimestamp();
      default:
        // fallback to default converter
        throw new UnsupportedOperationException("No support data type: " + type);
    }
  }

  private static DeserializationRuntimeConverter createBooleanConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Boolean) {
          return dbzObj;
        } else if (dbzObj instanceof Byte) {
          return (byte) dbzObj != 0;
        } else if (dbzObj instanceof Short) {
          return (short) dbzObj != 0;
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).shortValue() != 0;
        } else {
          return Boolean.parseBoolean(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createByteConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Byte) {
          return dbzObj;
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).byteValue();
        } else {
          return Byte.parseByte(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createShortConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Byte) {
          return ((Byte) dbzObj).shortValue();
        } else if (dbzObj instanceof Short) {
          return dbzObj;
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).shortValue();
        } else {
          return Short.parseShort(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createIntegerConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Integer) {
          return dbzObj;
        } else if (dbzObj instanceof Long) {
          return ((Long) dbzObj).intValue();
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).intValue();
        } else {
          return Integer.parseInt(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createLongConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Integer) {
          return ((Integer) dbzObj).longValue();
        } else if (dbzObj instanceof Long) {
          return dbzObj;
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).longValue();
        } else {
          return Long.parseLong(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createFloatConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Float) {
          return dbzObj;
        } else if (dbzObj instanceof Double) {
          return ((Double) dbzObj).floatValue();
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).floatValue();
        } else {
          return Float.parseFloat(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter createDoubleConverter() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof Float) {
          return ((Float) dbzObj).doubleValue();
        } else if (dbzObj instanceof Double) {
          return dbzObj;
        } else if (dbzObj instanceof BigDecimal) {
          return ((BigDecimal) dbzObj).doubleValue();
        } else {
          return Double.parseDouble(dbzObj.toString());
        }
      }
    };
  }

  private static DeserializationRuntimeConverter convertToLocalTimeZoneTimestamp() {
    return new DeserializationRuntimeConverter() {

      private static final long serialVersionUID = 1L;

      @Override
      public Object convert(Object dbzObj) {
        if (dbzObj instanceof String) {
          String str = (String) dbzObj;
          // TIMESTAMP_LTZ type is encoded in string type
          Instant instant = Instant.parse(str);
          return TimestampData.fromInstant(instant);
        }
        throw new IllegalArgumentException(
            "Unable to convert to TimestampData from unexpected value '"
                + dbzObj
                + "' of type "
                + dbzObj.getClass().getName());
      }
    };
  }
}
