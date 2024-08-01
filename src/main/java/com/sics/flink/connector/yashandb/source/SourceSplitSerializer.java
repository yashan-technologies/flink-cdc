package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.source.cdc.split.SourceSplitBase;
import com.sics.flink.connector.yashandb.source.cdc.split.StreamSplitTempConvert;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBStreamSplit;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SourceSplitSerializer
    implements SimpleVersionedSerializer<SourceSplitBase>, Serializable {
  private static final Logger LOG = LoggerFactory.getLogger(SourceSplitSerializer.class);
  private static final int VERSION = 5;
  private static final ThreadLocal<DataOutputSerializer> SERIALIZER_CACHE =
      ThreadLocal.withInitial(() -> new DataOutputSerializer(64));

  private static final int SNAPSHOT_SPLIT_FLAG = 1;
  private static final int STREAM_SPLIT_FLAG = 2;

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(SourceSplitBase split) throws IOException {
    try {
      LOG.info("serialize: {}", split);
      if (split.isSnapshotSplit()) {
        // 序列化全量split
        // TODO:
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
          oos.writeObject(split.asSnapshotSplit());
        }
        return baos.toByteArray();
      } else {
        YashanDBStreamSplit streamSplit = split.asStreamSplit();
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
          oos.writeObject(StreamSplitTempConvert.of(streamSplit));
        }
        byte[] bytes = baos.toByteArray();
        streamSplit.setSerializedFormCache(bytes);
        return bytes;
      }
    } catch (IOException e) {
      throw e;
    }
  }

  @Override
  public SourceSplitBase deserialize(int version, byte[] serialized) throws IOException {
    LOG.info("deserialize:{}", serialized);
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
      Object deserializedObject = ois.readObject(); // 反序列化对象
      LOG.info("deserializeSplit:{}", deserializedObject);
      // 根据实际情况进行类型转换
      if (deserializedObject instanceof YashanDBSnapshotSplit) {
        // 现在您可以使用 yourObject 进行后续操作
        return (YashanDBSnapshotSplit) deserializedObject;
      } else if (deserializedObject instanceof StreamSplitTempConvert.StreamSplitState) {
        return StreamSplitTempConvert.of(
            (StreamSplitTempConvert.StreamSplitState) deserializedObject);
      }
      return null;
    } catch (IOException | ClassNotFoundException e) {
      // 处理异常
      throw e;
    }
  }
}
