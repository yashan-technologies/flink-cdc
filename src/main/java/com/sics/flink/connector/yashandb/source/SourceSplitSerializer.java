package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import java.io.IOException;
import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.catalog.TableChange;

public class SourceSplitSerializer
    implements SimpleVersionedSerializer<SourceSplitBase>, Serializable {
  private static final int VERSION = 5;
  private static final ThreadLocal<DataOutputSerializer> SERIALIZER_CACHE =
      ThreadLocal.withInitial(() -> new DataOutputSerializer(64));

  private static final int SNAPSHOT_SPLIT_FLAG = 1;
  private static final int STREAM_SPLIT_FLAG = 2;

  @Override
  public int getVersion() {
    return VERSION;
  }

  private void writeStartScn(String startScn, DataOutputSerializer out) throws IOException {
    out.writeBoolean(startScn != null);
    if (startScn != null) {
      byte[] offsetBytes = serialize(startScn);
      out.writeInt(offsetBytes.length);
      out.write(offsetBytes);
    }
  }

  private String readStartScn(DataInputDeserializer in) throws IOException {
    boolean offsetNonNull = in.readBoolean();
    if (offsetNonNull) {
      int offsetBytesLength = in.readInt();
      byte[] offsetBytes = new byte[offsetBytesLength];
      in.readFully(offsetBytes);
      return deserialize(offsetBytes);
    } else {
      return null;
    }
  }

  public String deserialize(byte[] bytes) throws IOException {
    ObjectMapper objectMapper = new ObjectMapper();
    String scn = objectMapper.readValue(bytes, String.class);

    return scn;
  }

  public byte[] serialize(String startScn) throws IOException {
    // use JSON serialization
    ObjectMapper objectMapper = new ObjectMapper();
    return objectMapper.writeValueAsBytes(startScn);
  }

  public static void writeTableSchemas(
          Map<TableId, TableSchema> tableSchemaMap, DataOutputSerializer out) throws IOException {
    // TODO:null
  }

  @Override
  public byte[] serialize(SourceSplitBase split) throws IOException {
    if (split.isSnapshotSplit()) {
      // 序列化全量split
      // TODO:
      return null;
    } else {
      final YashanDBStreamSplit streamSplit = split.asStreamSplit();
      // optimization: the splits lazily cache their own serialized form
      if (streamSplit.getSerializedFormCache() != null) {
        return streamSplit.getSerializedFormCache();
      }
      final DataOutputSerializer out = SERIALIZER_CACHE.get();
      out.writeInt(STREAM_SPLIT_FLAG);
      out.writeUTF(streamSplit.splitId());
      out.writeUTF("");
      // TODO: 还未完成
      writeStartScn(streamSplit.getStartScn(), out);
      writeTableSchemas(streamSplit.getTableSchemas(), out);
      final byte[] result = out.getCopyOfBuffer();
      out.clear();
      // optimization: cache the serialized from, so we avoid the byte work during repeated
      // serialization
      streamSplit.setSerializedFormCache(result);
      return result;
    }
  }

  @Override
  public SourceSplitBase deserialize(int version, byte[] serialized) throws IOException {
    switch (version) {
      case 1:
      case 2:
      case 3:
      case 4:
      case 5:
        return deserializeSplit(version, serialized);
      default:
        throw new IOException("Unknown version: " + version);
    }
  }

  public SourceSplitBase deserializeSplit(int version, byte[] serialized) throws IOException {
    final DataInputDeserializer in = new DataInputDeserializer(serialized);

    int splitKind = in.readInt();
    if (splitKind == SNAPSHOT_SPLIT_FLAG) {
      // TODO:
      return null;
    } else if (splitKind == STREAM_SPLIT_FLAG) {
      String splitId = in.readUTF();
      // skip split Key Type
      in.readUTF();
      String startScn = readStartScn(in);

      Map<TableId, TableSchema> tableChangeMap = new HashMap<>();
      //            int totalFinishedSplitSize = finishedSplitsInfo.size();
      //            if (version >= 3) {
      //                totalFinishedSplitSize = in.readInt();
      //            }
      //
      //            boolean isSuspended = false;
      //            if (version == 5) {
      //                isSuspended = in.readBoolean();
      //            }
      in.releaseArrays();
      return new YashanDBStreamSplit(splitId, startScn, tableChangeMap);
    } else {
      throw new IOException("Unknown split kind: " + splitKind);
    }
  }
}
