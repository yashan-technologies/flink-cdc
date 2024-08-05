package com.sics.flink.connector.yashandb.source.cdc.assigner.state;

import com.sics.flink.connector.yashandb.source.SourceSplitSerializer;
import com.sics.flink.connector.yashandb.source.cdc.assigner.AssignerStatus;
import com.sics.flink.connector.yashandb.source.cdc.split.StreamSplitTempConvert;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class PendingSplitsStateSerializerTest {

  @Test
  void test() throws IOException {
    PendingSplitsStateSerializer splitsStateSerializer =
        new PendingSplitsStateSerializer(new SourceSplitSerializer());
    StreamPendingSplitsState pendingSplitsState1 =
        new StreamPendingSplitsState(
            true,
            new StreamSplitTempConvert.StreamSplitState(
                "1",
                1L,
                new StreamSplitTempConvert.PositionState(1, Byte.parseByte("1"), 1, 1, 1),
                "xx",
                new HashMap<>(),
                null,
                true,
                new ArrayList<>()));
    byte[] serialize1 = splitsStateSerializer.serialize(pendingSplitsState1);
    PendingSplitsState deserialize = splitsStateSerializer.deserialize(5, serialize1);
    Assertions.assertEquals(deserialize, pendingSplitsState1);

    SnapshotPendingSplitsState pendingSplitsState2 =
        new SnapshotPendingSplitsState(
            new ArrayList<>(),
            new ArrayList<>(),
            new HashMap<>(),
            new HashMap<>(),
            new HashMap<>(),
            false,
            AssignerStatus.INITIAL_ASSIGNING,
            1L,
            2L);

    byte[] serialize2 = splitsStateSerializer.serialize(pendingSplitsState2);
    PendingSplitsState deserialize2 = splitsStateSerializer.deserialize(5, serialize2);
    Assertions.assertEquals(deserialize2, pendingSplitsState2);

    HybridPendingSplitsState pendingSplitsState3 =
        new HybridPendingSplitsState(pendingSplitsState2, pendingSplitsState1);

    byte[] serialize3 = splitsStateSerializer.serialize(pendingSplitsState3);
    PendingSplitsState deserialize3 = splitsStateSerializer.deserialize(5, serialize3);
    Assertions.assertEquals(deserialize3, pendingSplitsState3);
  }
}
