package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.metadata.TableSchema;
import com.sics.flink.connector.yashandb.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.split.YashanDBStreamSplit;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Map;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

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
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeInt(SNAPSHOT_SPLIT_FLAG);
        oos.writeObject(split.asSnapshotSplit());
      }
      return baos.toByteArray();
    } else {
      YashanDBStreamSplit streamSplit = split.asStreamSplit();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeInt(SNAPSHOT_SPLIT_FLAG);
        oos.writeObject(streamSplit);
      }
      byte[] bytes = baos.toByteArray();
      streamSplit.setSerializedFormCache(bytes);
      return bytes;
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
        try {
          return deserializeSplit(version, serialized);
        } catch (ClassNotFoundException e) {
          throw new RuntimeException(e);
        }
      default:
        throw new IOException("Unknown version: " + version);
    }
  }

  public SourceSplitBase deserializeSplit(int version, byte[] serialized)
      throws IOException, ClassNotFoundException {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
        ObjectInputStream ois = new ObjectInputStream(bais)) {

      // 读取和反序列化对象
      int flag = ois.readInt(); // 读取写入的标志位，如果需要
      Object deserializedObject = ois.readObject(); // 反序列化对象

      // 根据实际情况进行类型转换
      if (deserializedObject instanceof YashanDBSnapshotSplit) {
        // 现在您可以使用 yourObject 进行后续操作
        return (YashanDBSnapshotSplit) deserializedObject;
      } else if (deserializedObject instanceof YashanDBStreamSplit) {
        return (YashanDBStreamSplit) deserializedObject;
      }
      return null;
    } catch (IOException | ClassNotFoundException e) {
      // 处理异常
      throw e;
    }
  }
}
