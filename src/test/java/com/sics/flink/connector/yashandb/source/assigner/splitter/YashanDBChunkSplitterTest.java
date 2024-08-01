package com.sics.flink.connector.yashandb.source.assigner.splitter;

import com.sics.flink.connector.yashandb.config.YashanDBSourceConfig;
import com.sics.flink.connector.yashandb.config.YashanDBSourceConfigFactory;
import com.sics.flink.connector.yashandb.metadata.TableId;
import com.sics.flink.connector.yashandb.source.cdc.assigner.splitter.YashanDBChunkSplitter;
import com.sics.flink.connector.yashandb.source.cdc.split.YashanDBSnapshotSplit;
import java.util.List;
import org.junit.Test;

public class YashanDBChunkSplitterTest {
  @Test
  public void testGenerateSplit() {
    YashanDBSourceConfig config =
        new YashanDBSourceConfigFactory()
            .hostname("192.168.8.203")
            .port(2688)
            .username("SYS")
            .password("Cod-2022")
            .tableList("TEST1.TAB2")
            .create(0);
    YashanDBChunkSplitter chunkSplitter = new YashanDBChunkSplitter(config);
    List<YashanDBSnapshotSplit> snapshotSplits =
        chunkSplitter.generateSplit(new TableId("TEST1", "TAB2"));
    System.out.println(snapshotSplits);
  }
}
