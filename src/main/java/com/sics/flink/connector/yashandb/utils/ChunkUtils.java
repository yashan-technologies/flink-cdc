package com.sics.flink.connector.yashandb.utils;

import com.sics.flink.connector.yashandb.metadata.TableColumn;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.flink.table.api.ValidationException;

public class ChunkUtils {
  private ChunkUtils() {}

  public static TableColumn getChunkKeyColumn(
      TableSchema tableSchema, @Nullable String chunkKeyColumn) {
    if (chunkKeyColumn != null) {
      Optional<String> optional =
          tableSchema.getPrimaryColumns().stream()
              .filter(col -> chunkKeyColumn.equals(col))
              .findFirst();
      if (optional.isPresent()) {
        String col = optional.get();
        return tableSchema.getColumnList().stream()
            .filter(tableColumn -> col.equals(tableColumn.getColName()))
            .findFirst()
            .get();
      }
      throw new ValidationException(
          String.format(
              "Chunk key column '%s' doesn't exist in the primary key [%s] of the table %s.",
              chunkKeyColumn,
              String.join(",", tableSchema.getPrimaryColumns()),
              tableSchema.getTableId()));
    }

    // Use the ROWID column as the chunk key column by default for oracle cdc connector
    return new TableColumn("ROWID", 0);
  }
}
