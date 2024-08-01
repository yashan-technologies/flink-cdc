package com.sics.flink.connector.yashandb.source.cdc.deserialization;

import com.sics.flink.connector.yashandb.converter.DeserializationConverterFactory;
import com.sics.flink.connector.yashandb.source.cdc.record.ChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.DmlChangeEvent;
import com.sics.flink.connector.yashandb.source.cdc.record.SourceRecord;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.DmlType;
import com.sics.ystream.result.YstreamColumn;
import com.sics.ystream.result.YstreamColumns;
import com.sics.ystream.result.YstreamDml;
import com.sics.ystream.result.YstreamLcrInterface;
import java.util.List;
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

  private volatile int num = 0;

  @Override
  public void deserialize(SourceRecord record, Collector<RowData> out) throws Exception {
    System.out.println("接收到数据：" + (++num) + ", 数据：" + record.getOp());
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

  /**
   * 此接口是提供给Ystream的
   *
   * @param lcr
   * @param tableMetadata
   * @return
   * @throws YstreamException
   */
  public RowData deserialize(YstreamLcrInterface lcr, TableMetadata tableMetadata)
      throws YstreamException {
    return null;
  }

  private void deserialize(YstreamDml dml) throws Exception {
    DmlType dmlType = dml.getDmlType();
    //        if (dmlType.equals(DmlType.INSERT)) {
    //            queue.put(extractAfterRow(dml));
    //        }else if (dmlType == DmlType.UPDATE){
    //            queue.put(extractBeforeRow(dml));
    //            queue.put(extractAfterRow(dml));
    //        }else if (dmlType == DmlType.DELETE){
    //            queue.put(extractBeforeRow(dml));
    //        }else {
    //            throw new UnsupportedOperationException("no support dml type: "+ dmlType );
    //        }
  }

  private GenericRowData extractChunkAfterRow(YstreamDml dml) throws Exception {
    YstreamColumns newValues = dml.getNewValues();
    GenericRowData rowData = new GenericRowData(newValues.getColumnCount());
    List<YstreamColumn> columns = newValues.getColumns();
    int chunkDataCount = dml.getChunkDataCount();
    //    for (int i = 0; i < newValues.getColumnCount(); i++) {
    //      rowData.setField(1, converters[i].convert(columns.get(i).getBytes()));
    //    }
    return rowData;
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
