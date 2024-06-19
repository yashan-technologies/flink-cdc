/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.sics.flink.connector.yashandb.internal.executor;

import com.yashandb.jdbc.YasStatement;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * Currently, this statement executor is only used for table/sql to buffer insert/update/delete
 * events, and reduce them in buffer before submit to external database.
 */
public final class TableBufferReducedStatementExecutor
        implements JdbcBatchStatementExecutor<RowData> {

    //    use TableSimpleStatementExecutor
    private final JdbcBatchStatementExecutor<RowData> upsertExecutor;
    // use TableSimpleStatementExecutor
    private final JdbcBatchStatementExecutor<RowData> deleteExecutor;
    private final Function<RowData, RowData> keyExtractor;
    private final Function<RowData, RowData> valueTransform;
    // the mapping is [KEY, <+/-, VALUE>]
    private final Map<RowData, Tuple2<Boolean, RowData>> reduceBuffer = new HashMap<>();
    private static final Logger LOG =
            LoggerFactory.getLogger(TableBufferReducedStatementExecutor.class);

    public TableBufferReducedStatementExecutor(
            JdbcBatchStatementExecutor<RowData> upsertExecutor,
            JdbcBatchStatementExecutor<RowData> deleteExecutor,
            Function<RowData, RowData> keyExtractor,
            Function<RowData, RowData> valueTransform) {
        this.upsertExecutor = upsertExecutor;
        this.deleteExecutor = deleteExecutor;
        this.keyExtractor = keyExtractor;
        this.valueTransform = valueTransform;
    }

    @Override
    public void prepareStatements(Connection connection) throws SQLException {
        upsertExecutor.prepareStatements(connection);
        deleteExecutor.prepareStatements(connection);
    }

    @Override
    public void addToBatch(RowData record) throws SQLException {
        RowData key = keyExtractor.apply(record);
        boolean flag = changeFlag(record.getRowKind());
        RowData value = valueTransform.apply(record); // copy or not
        reduceBuffer.put(key, Tuple2.of(flag, value));
    }

    /**
     * Returns true if the row kind is INSERT or UPDATE_AFTER, returns false if the row kind is
     * DELETE or UPDATE_BEFORE.
     */
    private boolean changeFlag(RowKind rowKind) {
        switch (rowKind) {
            case INSERT:
            case UPDATE_AFTER:
                return true;
            case DELETE:
            case UPDATE_BEFORE:
                return false;
            default:
                throw new UnsupportedOperationException(
                        String.format(
                                "Unknown row kind, the supported row kinds is: INSERT, UPDATE_BEFORE, UPDATE_AFTER,"
                                        + " DELETE, but get: %s.",
                                rowKind));
        }
    }

    @Override
    public void executeBatch() throws SQLException {
        long start = System.currentTimeMillis();
        LOG.info("start add batch, batch size: {}, batch time: {}", reduceBuffer.size(), start);
        int upsertSize = 0;
        int deleteSize = 0;
        for (Map.Entry<RowData, Tuple2<Boolean, RowData>> entry : reduceBuffer.entrySet()) {
            if (entry.getValue().f0) {
                upsertSize++;
                upsertExecutor.addToBatch(entry.getValue().f1);
            } else {
                // delete by key
                deleteSize++;
                deleteExecutor.addToBatch(entry.getKey());
            }
        }
        long batchEnd = System.currentTimeMillis();
        LOG.info(
                "end batch , batch size: {}, consume time: {}",
                reduceBuffer.size(),
                batchEnd - start);
        upsertExecutor.executeBatch();
        if (upsertExecutor instanceof TableSimpleStatementExecutor){
            dealWithFailedRecord(upsertSize, ((TableSimpleStatementExecutor) upsertExecutor).getPreparedStatement());
        }
        deleteExecutor.executeBatch();
        if (deleteExecutor instanceof TableSimpleStatementExecutor){
            dealWithFailedRecord(deleteSize, ((TableSimpleStatementExecutor) deleteExecutor).getPreparedStatement());
        }
        long excuteBatchEnd = System.currentTimeMillis();
        LOG.info(
                "end execute , batch size: {}, consume time: {}",
                reduceBuffer.size(),
                excuteBatchEnd - batchEnd);
        reduceBuffer.clear();
    }


    private void dealWithFailedRecord(int bufferSize, PreparedStatement statement) {
        String msg;
        for (int i = 0; i < bufferSize; i++) {
            if ((msg = ((YasStatement) statement).getBatchError(i)) != null) {
                LOG.info("batch error: {}",msg);
                RuntimeException runtimeException = new RuntimeException("batch error: " + msg);
                throw runtimeException;
            }
        }
    }

    @Override
    public void closeStatements() throws SQLException {
        upsertExecutor.closeStatements();
        deleteExecutor.closeStatements();
    }

    @Override
    public long getBufferSize() {
        return reduceBuffer.size();
    }
}
