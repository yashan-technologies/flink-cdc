package com.sics.flink.connector.yashandb.split;

import com.sics.ystream.metadata.TableId;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.TableChange;

public class YashanDBStreamSplit extends YashanDBSourceSplit {
  private final String startScn;
  private final Map<TableId, TableChange> tableSchemas;
  @Nullable transient byte[] serializedFormCache;

  public YashanDBStreamSplit(
      String splitId, String startScn, Map<TableId, TableChange> tableSchemas) {
    super(splitId);
    this.startScn = startScn;
    this.tableSchemas = tableSchemas;
  }

  public String getStartScn() {
    return startScn;
  }

  public Map<TableId, TableChange> getTableSchemas() {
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
