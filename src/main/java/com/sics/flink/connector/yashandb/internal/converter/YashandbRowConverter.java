package com.sics.flink.connector.yashandb.internal.converter;

import com.sics.flink.connector.yashandb.converter.AbstractJdbcRowConverter;
import com.sics.flink.connector.yashandb.statement.FieldNamedPreparedStatement;
import com.yashandb.jdbc.YasBlob;
import com.yashandb.jdbc.YasClob;
import com.yashandb.jdbc.YasConnection;
import com.yashandb.jdbc.YasRowID;
import com.yashandb.json.YasonArray;
import org.apache.flink.shaded.guava30.com.google.common.primitives.Bytes;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeUtils;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Runtime converter that responsible to convert between JDBC object and Flink internal object for
 * Yashandb.
 */
public class YashandbRowConverter extends AbstractJdbcRowConverter {

    private static final long serialVersionUID = 1L;
    private Map<Integer, String> indexUDTTypeMap;

    public YashandbRowConverter(RowType rowType) {
        super(rowType);
    }

    @Override
    public FieldNamedPreparedStatement toExternal(
            RowData rowData, FieldNamedPreparedStatement statement) throws SQLException {
        for (int index = 0; index < rowData.getArity(); index++) {
            toExternalConverters[index].serialize(rowData, index, statement);
        }
        for (int index = rowData.getArity(); index < rowData.getArity(); index++) {
            toExternalConverters[index].serialize(rowData, index + rowData.getArity(), statement);
        }
        return statement;
    }

    @Override
    public JdbcDeserializationConverter createInternalConverter(LogicalType type) {
        switch (type.getTypeRoot()) {
            case NULL:
                return val -> null;
            case BOOLEAN:
            case FLOAT:
            case DOUBLE:
                return val -> val;
            case TINYINT:
                return val ->
                        val instanceof BigDecimal
                                ? ((BigDecimal) val).byteValue()
                                : val instanceof Integer ? ((Integer) val).byteValue() : val;
            case SMALLINT:
                return val ->
                        val instanceof BigDecimal
                                ? ((BigDecimal) val).shortValue()
                                : val instanceof Integer ? ((Integer) val).shortValue() : val;
            case INTEGER:
                return val -> val instanceof BigDecimal ? ((BigDecimal) val).intValue() : val;
            case BIGINT:
                return val -> val instanceof BigDecimal ? ((BigDecimal) val).longValue() : val;
            case DECIMAL:
                final int precision = ((DecimalType) type).getPrecision();
                final int scale = ((DecimalType) type).getScale();
                return val ->
                        val instanceof BigInteger
                                ? DecimalData.fromBigDecimal(
                                        new BigDecimal((BigInteger) val, 0), precision, scale)
                                : DecimalData.fromBigDecimal((BigDecimal) val, precision, scale);
            case CHAR:
            case VARCHAR:
                return val ->
                        (val instanceof YasClob)
                                ? StringData.fromString(
                                        ((YasClob) val)
                                                .getSubString(1L, (int) ((YasClob) val).length()))
                                : (val instanceof YasRowID)
                                        ? StringData.fromString(val.toString())
                                        : StringData.fromString((String) val);
            case BINARY:
            case VARBINARY:
            case RAW:
                return val ->
                        val instanceof byte[]
                                ? val
                                : val instanceof YasBlob
                                        ? ((YasBlob) val)
                                                .getBytes(1, (int) ((YasBlob) val).length())
                                        : val instanceof Boolean
                                                ? ((Boolean) val
                                                        ? Bytes.toArray(Collections.singleton(1))
                                                        : Bytes.toArray(Collections.singleton(0)))
                                                : val.toString().getBytes();

            case INTERVAL_YEAR_MONTH:
            case INTERVAL_DAY_TIME:
                return val -> val;
            case DATE:
                return val ->
                        val instanceof Timestamp
                                ? (int)
                                        (((Timestamp) val)
                                                .toLocalDateTime()
                                                .toLocalDate()
                                                .toEpochDay())
                                : (int) (((Date) val).toLocalDate().toEpochDay());
            case TIME_WITHOUT_TIME_ZONE:
                return val -> (int) (((Time) val).toLocalTime().toNanoOfDay() / 1_000_000L);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
                return val -> TimestampData.fromTimestamp((Timestamp) val);
            case ARRAY:
                ArrayType arrayType = (ArrayType) type;
                final Class<?> elementClass =
                        LogicalTypeUtils.toInternalConversionClass(arrayType.getElementType());
                final JdbcDeserializationConverter elementConverter =
                        createNullableInternalConverter(arrayType.getElementType());
                return val -> {
                    Object[] objects = ((YasonArray) val).getValue().toArray();
                    final Object[] array =
                            (Object[]) Array.newInstance(elementClass, objects.length);
                    for (int i = 0; i < objects.length; i++) {
                        array[i] = elementConverter.deserialize(objects[i]);
                    }
                    return new GenericArrayData(array);
                };
            case ROW:
            case MAP:
            case MULTISET:
            default:
                return super.createInternalConverter(type);
        }
    }

    @Override
    protected JdbcSerializationConverter createExternalConverter(LogicalType type) {
        switch (type.getTypeRoot()) {
            case ARRAY:
                return (val, index, statement) -> {
                    ArrayData arrayData = val.getArray(index);
                    Object[] objects;
                    if (arrayData instanceof GenericArrayData) {
                        GenericArrayData data = (GenericArrayData) arrayData;
                        if (data.isPrimitiveArray()) {
                            objects = data.toObjectArray();
                        } else {
                            LogicalType lt = ((ArrayType) type).getElementType();
                            if (LogicalTypeRoot.VARCHAR.equals(lt.getTypeRoot())) {
                                objects =
                                        Arrays.stream(data.toObjectArray())
                                                .map(Object::toString)
                                                .toArray();
                            } else {
                                objects = data.toObjectArray();
                            }
                        }
                    } else {
                        BinaryArrayData data = (BinaryArrayData) arrayData;
                        LogicalType lt = ((ArrayType) type).getElementType();
                        Object[] objects1 = data.toObjectArray(lt);
                        if (LogicalTypeRoot.VARCHAR.equals(lt.getTypeRoot())) {
                            objects = Arrays.stream(objects1).map(Objects::toString).toArray();
                        } else {
                            objects = objects1;
                        }
                    }

                    java.sql.Array array =
                            ((YasConnection) statement.getPreparedStatement().getConnection())
                                    .createArray(this.indexUDTTypeMap.get(index), objects);

                    statement.setArray(index, array);
                };
            default:
                return super.createExternalConverter(type);
        }
    }

    public void reCreateExternalConverter(Map<Integer, String> indexUDTTypeMap) {
        this.indexUDTTypeMap = indexUDTTypeMap;
        this.toInternalConverters = new JdbcDeserializationConverter[rowType.getFieldCount()];
        this.toExternalConverters = new JdbcSerializationConverter[rowType.getFieldCount()];
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            toInternalConverters[i] = createNullableInternalConverter(rowType.getTypeAt(i));
            toExternalConverters[i] = createNullableExternalConverter(fieldTypes[i]);
        }
    }

    @Override
    public String converterName() {
        return "Yashandb";
    }
}
