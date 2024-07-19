package com.sics.flink.connector.yashandb.converter;

import com.sics.flink.connector.yashandb.source.deserialization.YstreamDeserializationSchema;
import com.sics.ystream.exception.YstreamException;
import com.sics.ystream.metadata.TableMetadata;
import com.sics.ystream.result.DmlType;
import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.YstreamColumn;
import com.sics.ystream.result.YstreamColumns;
import com.sics.ystream.result.YstreamDml;
import com.sics.ystream.result.YstreamLcrInterface;
import com.sics.ystream.result.YstreamXactBegin;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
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
  public void deserialize(
      YstreamLcrInterface lcr, TableMetadata tableMetadata, Collector<RowData> out)
      throws Exception {
    LcrType lcrType = lcr.getLcrType();
    switch (lcrType) {
      case YSTREAM_DDL:
        throw new UnsupportedOperationException("No support DDL");
      case YSTREAM_DML:
        if (lcr instanceof YstreamDml) {
          YstreamDml dml = (YstreamDml) lcr;
          DmlType dmlType = ((YstreamDml) lcr).getDmlType();
          System.out.println("dmlType");
          switch (dmlType) {
            case INSERT:
              GenericRowData rowData = extractAfterRow(dml);
              rowData.setRowKind(RowKind.INSERT);
              out.collect(rowData);
              break;
            case DELETE:
              GenericRowData delete = extractBeforeRow(dml);
              delete.setRowKind(RowKind.DELETE);
              out.collect(delete);
              break;
            case UPDATE:
              GenericRowData beforeRow = extractBeforeRow(dml);
              beforeRow.setRowKind(RowKind.UPDATE_BEFORE);
              out.collect(beforeRow);
              GenericRowData afterRow = extractAfterRow(dml);
              afterRow.setRowKind(RowKind.UPDATE_AFTER);
              out.collect(afterRow);
              break;
            case CHUNK:
            default:
              throw new IllegalArgumentException("Ystream dmlType type: " + dmlType);
          }
        } else {
          throw new IllegalArgumentException(
              "Ystream type: " + lcrType + " , but lcr ! instanceof YstreamXactBegin");
        }
        break;
      case YSTREAM_XACT:
        if (lcr instanceof YstreamXactBegin) {
          //                    System.out.println(lcr);
          //                    return new YstreamEvent(lcrType, lcr.getTransactionId(),
          // ((YstreamXactBegin) lcr).getXactType());
        } else {
          throw new IllegalArgumentException(
              "Ystream type: " + lcrType + " , but lcr ! instanceof YstreamXactBegin");
        }
      case YSTREAM_CHUNK:
      case YSTREAM_METADATA:
      default:
        LOG.info("other record, skip :{}", lcr);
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

  private GenericRowData extractAfterRow(YstreamDml dml) throws Exception {
    YstreamColumns newValues = dml.getNewValues();
    int columnCount = newValues.getColumnCount();
    GenericRowData rowData = new GenericRowData(columnCount);
    List<YstreamColumn> columns =
        newValues.getColumns().stream()
            .filter(ystreamColumn -> !ystreamColumn.getColumn().isDeleted())
            .sorted(Comparator.comparing(YstreamColumn::getColId))
            .collect(Collectors.toList());
    for (int i = 0; i < columnCount; i++) {
      YstreamColumn ystreamColumn = columns.get(i);
      Object data = converters[i].convert(ystreamColumn.getData());
      rowData.setField(i, data);
    }
    return rowData;
  }

  private GenericRowData extractBeforeRow(YstreamDml dml) throws Exception {
    YstreamColumns oldValues = dml.getOldValues();
    int columnCount = oldValues.getColumnCount();
    GenericRowData rowData = new GenericRowData(columnCount);
    List<YstreamColumn> columns =
        oldValues.getColumns().stream()
            .filter(ystreamColumn -> !ystreamColumn.getColumn().isDeleted())
            .sorted(Comparator.comparing(YstreamColumn::getColId))
            .collect(Collectors.toList());
    for (int i = 0; i < columnCount; i++) {
      YstreamColumn ystreamColumn = columns.get(i);
      Object data = ystreamColumn.getData();
      rowData.setField(i, data);
    }
    return rowData;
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
