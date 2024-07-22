package com.sics.flink.connector.yashandb.split;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.TableChange;

public class YashanDBStreamSplit extends SourceSplitBase {
  private final String startScn;
  private final Map<TableId,TableSchema> tableSchemas;
  @Nullable transient byte[] serializedFormCache;

  public YashanDBStreamSplit(
      String splitId, String startScn, Map<TableId,TableSchema> tableSchemas) {
    super(splitId);
    this.startScn = startScn;
    this.tableSchemas = tableSchemas;
  }

  public String getStartScn() {
    return startScn;
  }

  public Map<TableId,TableSchema> getTableSchemas() {
    return tableSchemas;
  }

  @Nullable
  public byte[] getSerializedFormCache() {
    return serializedFormCache;
  }

  public void setSerializedFormCache(@Nullable byte[] serializedFormCache) {
    this.serializedFormCache = serializedFormCache;
  }
}
