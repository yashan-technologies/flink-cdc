package com.sics.flink.connector.yashandb.source.cdc.deserialization;

import com.sics.flink.connector.yashandb.converter.DeserializationConverterFactory;
import com.sics.flink.connector.yashandb.source.cdc.record.ChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.flink.util.FlinkException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RowDataYstreamDeserializeSchema implements YstreamDeserializationSchema<RowData> {
  private static final Logger LOG = LoggerFactory.getLogger(RowDataYstreamDeserializeSchema.class);
  private static final long serialVersionUID = 1L;

  /** TypeInformation of the produced {@link RowData}. * */
  private final TypeInformation<RowData> resultTypeInfo;

  private final RowType physicalDataType;

  private final DeserializationConverterFactory.DeserializationRuntimeConverter[] converters;

  public RowDataYstreamDeserializeSchema(
      RowType physicalDataType, TypeInformation<RowData> resultTypeInfo) {
    this.physicalDataType = physicalDataType;
    this.resultTypeInfo = resultTypeInfo;
    this.converters = DeserializationConverterFactory.createConverters(physicalDataType);
  }

  @Override
  public void deserialize(SourceRecord record, Collector<RowData> out) throws Exception {
    switch (record.getOp()) {
      case DDL:
        throw new UnsupportedOperationException("No support DDL");
      case DML_I:
        GenericRowData rowData = extractAfterRow(record);
        rowData.setRowKind(RowKind.INSERT);
        out.collect(rowData);
        break;
      case DML_U:
        GenericRowData updateBefore = extractBeforeRow(record);
        updateBefore.setRowKind(RowKind.UPDATE_BEFORE);
        out.collect(updateBefore);
        GenericRowData updateAfter = extractAfterRow(record);
        updateAfter.setRowKind(RowKind.UPDATE_AFTER);
        out.collect(updateAfter);
        break;
      case DML_D:
        GenericRowData delete = extractBeforeRow(record);
        delete.setRowKind(RowKind.DELETE);
        out.collect(delete);
        break;
      case CHUNK:
      default:
        LOG.info("other record, skip :{}", record.getOp());
    }
  }

  private GenericRowData extractAfterRow(SourceRecord dml) throws Exception {
    ChangeEvent changeEvent = dml.getChangeEvent();
    if (changeEvent instanceof DmlChangeEvent) {
      DmlChangeEvent dmlChangeEvent = (DmlChangeEvent) changeEvent;
      Object[] newValues = dmlChangeEvent.getNewValues();
      int length = newValues.length;
      GenericRowData rowData = new GenericRowData(length);
      for (int i = 0; i < length; i++) {
        Object data = converters[i].convert(newValues[i]);
        rowData.setField(i, data);
      }
      return rowData;
    } else {
      throw new FlinkException(
          " error reason that is dml class is :" + changeEvent.getClass().getName());
    }
  }

  private GenericRowData extractBeforeRow(SourceRecord dml) throws Exception {
    ChangeEvent changeEvent = dml.getChangeEvent();
    if (changeEvent instanceof DmlChangeEvent) {
      DmlChangeEvent dmlChangeEvent = (DmlChangeEvent) changeEvent;
      Object[] oldValues = dmlChangeEvent.getOldValues();
      int length = oldValues.length;
      GenericRowData rowData = new GenericRowData(length);
      for (int i = 0; i < length; i++) {
        Object data = converters[i].convert(oldValues[i]);
        rowData.setField(i, data);
      }
      return rowData;
    } else {
      throw new FlinkException(
          " error reason that is dml class is :" + changeEvent.getClass().getName());
    }
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return resultTypeInfo;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  public static class Builder {
    private RowType physicalRowType;
    private TypeInformation<RowData> resultTypeInfo;

    public Builder setPhysicalRowType(RowType physicalRowType) {
      this.physicalRowType = physicalRowType;
      return this;
    }

    public Builder setResultTypeInfo(TypeInformation<RowData> resultTypeInfo) {
      this.resultTypeInfo = resultTypeInfo;
      return this;
    }

    public RowDataYstreamDeserializeSchema build() {
      return new RowDataYstreamDeserializeSchema(physicalRowType, resultTypeInfo);
    }
  }
}
