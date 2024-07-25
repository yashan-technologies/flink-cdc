package com.sics.flink.connector.yashandb.source.reader;

import com.sics.flink.connector.yashandb.split.SourceRecords;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;

/**
 * 提供给{@link org.apache.flink.connector.base.source.reader.SourceReaderBase }fetch数据使用。 在{@link
 * org.apache.flink.connector.base.source.reader.SourceReaderBase#pollNext(ReaderOutput)}
 * }里队列取出{@link ChangeEventRecords}. 第一步：将ChangeEventRecords的split移动，最开始是传进来的split下 第二步：循环调用{@link
 * ChangeEventRecords#nextRecordFromSplit()} 第三步：判断读取的数据是否是NULL, 如果不是NULL,就将数据提交，继续循环调用{@link
 * ChangeEventRecords#nextRecordFromSplit()} 第四步：如果数据为NULL,
 * 说明此ChangeEventRecords的当前split已经没有数据了，移动到下一个split 第五步：如果下一个split为NULL,
 * 说明当前的此ChangeEventRecords已经fetch结束，调用{@link ChangeEventRecords#finishedSplits()}检查split是否结束。
 * 如果结束了就调用{@link
 * com.sics.flink.connector.yashandb.source.YashanDBSourceReader#onSplitFinished(Map)}
 *
 * <p>总结：{@link ChangeEventRecords}有四种
 * 第一种：全量split数据，但是数据不是结束的数据，ChangeEventRecords必须满足：splitId必须有数据，recordsForSplit填入数据，finishedSnapshotSplits不要填。
 * 第二种：全量split数据，但是数据是结束的数据。ChangeEventRecords必须满足：splitId必须有，recordsForSplit填入数据，finishedSnapshotSplits填结束的splitId。
 * 第三种：全量split数据，但是数据是NULL。ChangeEventRecords必须满足：splitId是NULL，recordsForSplit是NULL，finishedSnapshotSplits填结束的splitId。
 * 第四种：增量数据. ChangeEventRecords必须满足：splitId必须有数据，recordsForSplit填入数据，finishedSnapshotSplits不要填。
 */
public class ChangeEventRecords implements RecordsWithSplitIds<SourceRecords> {

  @Nullable private String splitId;
  @Nullable private Iterator<SourceRecords> recordsForCurrentSplit;
  @Nullable private final Iterator<SourceRecords> recordsForSplit;
  private final Set<String> finishedSnapshotSplits;

  public ChangeEventRecords(
      @Nullable String splitId,
      @Nullable Iterator recordsForSplit,
      Set<String> finishedSnapshotSplits) {
    this.splitId = splitId;
    this.recordsForSplit = recordsForSplit;
    this.finishedSnapshotSplits = finishedSnapshotSplits;
  }

  @Nullable
  @Override
  public String nextSplit() {
    // move the split one (from current value to null)
    final String nextSplit = this.splitId;
    this.splitId = null;

    // move the iterator, from null to value (if first move) or to null (if second move)
    this.recordsForCurrentSplit = nextSplit != null ? this.recordsForSplit : null;
    return nextSplit;
  }

  @Nullable
  @Override
  public SourceRecords nextRecordFromSplit() {
    final Iterator<SourceRecords> recordsForSplit = this.recordsForCurrentSplit;
    if (recordsForSplit != null) {
      if (recordsForSplit.hasNext()) {
        return recordsForSplit.next();
      } else {
        return null;
      }
    } else {
      throw new IllegalStateException();
    }
  }

  @Override
  public Set<String> finishedSplits() {
    return finishedSnapshotSplits;
  }

  public static ChangeEventRecords forRecords(
      final String splitId, final Iterator<SourceRecords> recordsForSplit) {
    return new ChangeEventRecords(splitId, recordsForSplit, Collections.emptySet());
  }

  public static ChangeEventRecords forSnapshotFinishRecords(
      final String splitId, final Iterator<SourceRecords> recordsForSplit) {
    return new ChangeEventRecords(splitId, recordsForSplit, Collections.singleton(splitId));
  }

  public static ChangeEventRecords forFinishedSplit(final String splitId) {
    return new ChangeEventRecords(null, null, Collections.singleton(splitId));
  }
}
