package com.sics.flink.connector.yashandb.source.record;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.split.Operation;
import com.sics.ystream.result.YstreamColumnMetadata;
import java.nio.charset.Charset;
import java.util.List;

public class MetadataChangeEvent implements ChangeEvent {
  private final TableId tableId;
  private final boolean isUpdate;
  private final Charset charset;
  private final Charset nationalCharset;
  private final List<YstreamColumnMetadata> columnMetadatas;

  public MetadataChangeEvent(
      TableId tableId,
      boolean isUpdate,
      Charset charset,
      Charset nationalCharset,
      List<YstreamColumnMetadata> columnMetadatas) {
    this.tableId = tableId;
    this.isUpdate = isUpdate;
    this.charset = charset;
    this.nationalCharset = nationalCharset;
    this.columnMetadatas = columnMetadatas;
  }

  @Override
  public Operation getOp() {
    return Operation.METADATA;
  }

  public TableId getTableId() {
    return tableId;
  }

  public boolean isUpdate() {
    return isUpdate;
  }

  public Charset getCharset() {
    return charset;
  }

  public Charset getNationalCharset() {
    return nationalCharset;
  }

  public List<YstreamColumnMetadata> getColumnMetadatas() {
    return columnMetadatas;
  }

  @Override
  public String toString() {
    return "MetadataChangeEvent{"
        + "tableId="
        + tableId
        + ", isUpdate="
        + isUpdate
        + ", charset="
        + charset
        + ", nationalCharset="
        + nationalCharset
        + ", columnMetadatas="
        + columnMetadatas
        + '}';
  }
}
