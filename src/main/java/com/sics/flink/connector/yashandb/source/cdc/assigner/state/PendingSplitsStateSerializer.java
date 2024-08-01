package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import com.sics.flink.connector.yashandb.source.SourceSplitSerializer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;

/** 序列化暂停的split的状态。 */
public class PendingSplitsStateSerializer implements SimpleVersionedSerializer<PendingSplitsState> {

  private static final int VERSION = 6;
  private static final ThreadLocal<DataOutputSerializer> SERIALIZER_CACHE =
      ThreadLocal.withInitial(() -> new DataOutputSerializer(64));

  private static final int SNAPSHOT_PENDING_SPLITS_STATE_FLAG = 1;
  private static final int STREAM_PENDING_SPLITS_STATE_FLAG = 2;
  private static final int HYBRID_PENDING_SPLITS_STATE_FLAG = 3;

  private final SourceSplitSerializer splitSerializer;

  public PendingSplitsStateSerializer(SourceSplitSerializer splitSerializer) {
    this.splitSerializer = splitSerializer;
  }

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(PendingSplitsState state) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(state);
    }
    return baos.toByteArray();
  }

  private void serializeStreamPendingSplitsState(
      StreamPendingSplitsState state, DataOutputSerializer out) throws IOException {
    out.writeBoolean(state.isStreamSplitAssigned());
  }

  @Override
  public PendingSplitsState deserialize(int version, byte[] serialized) throws IOException {
    switch (version) {
      case 1:
      case 2:
      case 3:
      case 4:
      case 5:
      case 6:
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
            ObjectInputStream ois = new ObjectInputStream(bais)) {

          // 读取和反序列化对象
          Object deserializedObject = ois.readObject(); // 反序列化对象

          // 根据实际情况进行类型转换
          if (deserializedObject instanceof PendingSplitsState) {
            return (PendingSplitsState) deserializedObject;
          }
          return null;
        } catch (IOException | ClassNotFoundException e) {
          // 处理异常
          throw new RuntimeException(e);
        }
      default:
        throw new IOException("Unknown version: " + version);
    }
  }
}
