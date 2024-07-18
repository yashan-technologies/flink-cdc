package com.sics.flink.connector.yashandb.source;

import com.sics.flink.connector.yashandb.split.StreamPendingSplitsState;
import java.io.IOException;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

public class PendingSplitsStateSerializer
    implements SimpleVersionedSerializer<StreamPendingSplitsState> {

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
  public byte[] serialize(StreamPendingSplitsState state) throws IOException {
    // optimization: the splits lazily cache their own serialized form
    if (state.getSerializedFormCache() != null) {
      return state.getSerializedFormCache();
    }
    final DataOutputSerializer out = SERIALIZER_CACHE.get();

    out.writeInt(splitSerializer.getVersion());
    if (state instanceof StreamPendingSplitsState) {
      out.writeInt(STREAM_PENDING_SPLITS_STATE_FLAG);
      serializeStreamPendingSplitsState((StreamPendingSplitsState) state, out);
    } else {
      // TODO: 仅全量+增量
      throw new IOException(
          "Unsupported to serialize PendingSplitsState class: " + state.getClass().getName());
    }

    final byte[] result = out.getCopyOfBuffer();
    // optimization: cache the serialized from, so we avoid the byte work during repeated
    // serialization
    state.setSerializedFormCache(result);
    out.clear();
    return result;
  }

  private void serializeStreamPendingSplitsState(
      StreamPendingSplitsState state, DataOutputSerializer out) throws IOException {
    out.writeBoolean(state.isStreamSplitAssigned());
  }

  @Override
  public StreamPendingSplitsState deserialize(int version, byte[] serialized) throws IOException {
    switch (version) {
      case 1:
      case 2:
        return deserializeLegacyPendingSplitsState(serialized);
      case 3:
      case 4:
      case 5:
      case 6:
        return deserializePendingSplitsState(version, serialized);
      default:
        throw new IOException("Unknown version: " + version);
    }
  }

  public StreamPendingSplitsState deserializeLegacyPendingSplitsState(byte[] serialized)
      throws IOException {
    final DataInputDeserializer in = new DataInputDeserializer(serialized);
    final int splitVersion = in.readInt();
    final int stateFlag = in.readInt();
    if (stateFlag == STREAM_PENDING_SPLITS_STATE_FLAG) {
      return deserializeStreamPendingSplitsState(in);
    } else {
      // TODO:
      throw new IOException("Unsupported to deserialize PendingSplitsState flag: " + stateFlag);
    }
  }

  private StreamPendingSplitsState deserializeStreamPendingSplitsState(DataInputDeserializer in)
      throws IOException {
    return new StreamPendingSplitsState(in.readBoolean());
  }

  public StreamPendingSplitsState deserializePendingSplitsState(int version, byte[] serialized)
      throws IOException {
    final DataInputDeserializer in = new DataInputDeserializer(serialized);
    final int splitVersion = in.readInt();
    final int stateFlag = in.readInt();
    if (stateFlag == STREAM_PENDING_SPLITS_STATE_FLAG) {
      return deserializeStreamPendingSplitsState(in);
    } else {
      // TODO:
      throw new IOException("Unsupported to deserialize PendingSplitsState flag: " + stateFlag);
    }
  }
}
