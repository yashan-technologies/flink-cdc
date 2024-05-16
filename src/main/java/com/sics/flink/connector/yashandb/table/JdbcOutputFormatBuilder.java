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

package com.sics.flink.connector.yashandb.table;

import com.sics.flink.connector.yashandb.JdbcExecutionOptions;
import com.sics.flink.connector.yashandb.converter.JdbcRowConverter;
import com.sics.flink.connector.yashandb.dialect.JdbcDialect;
import com.sics.flink.connector.yashandb.internal.JdbcOutputFormat;
import com.sics.flink.connector.yashandb.internal.connection.SimpleJdbcConnectionProvider;
import com.sics.flink.connector.yashandb.internal.executor.JdbcBatchStatementExecutor;
import com.sics.flink.connector.yashandb.internal.executor.TableBufferReducedStatementExecutor;
import com.sics.flink.connector.yashandb.internal.executor.TableBufferedStatementExecutor;
import com.sics.flink.connector.yashandb.internal.executor.TableInsertOrUpdateStatementExecutor;
import com.sics.flink.connector.yashandb.internal.executor.TableSimpleStatementExecutor;
import com.sics.flink.connector.yashandb.internal.options.InternalJdbcConnectionOptions;
import com.sics.flink.connector.yashandb.internal.options.JdbcDmlOptions;
import com.sics.flink.connector.yashandb.statement.FieldNamedPreparedStatement;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.Function;

import static org.apache.flink.table.data.RowData.createFieldGetter;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Builder for {@link JdbcOutputFormat} for Table/SQL. */
public class JdbcOutputFormatBuilder implements Serializable {

    private static final long serialVersionUID = 1L;

    private InternalJdbcConnectionOptions jdbcOptions;
    private JdbcExecutionOptions executionOptions;
    private JdbcDmlOptions dmlOptions;
    private TypeInformation<RowData> rowDataTypeInformation;
    private DataType[] fieldDataTypes;

    public JdbcOutputFormatBuilder() {}

    public JdbcOutputFormatBuilder setJdbcOptions(InternalJdbcConnectionOptions jdbcOptions) {
        this.jdbcOptions = jdbcOptions;
        return this;
    }

    public JdbcOutputFormatBuilder setJdbcExecutionOptions(JdbcExecutionOptions executionOptions) {
        this.executionOptions = executionOptions;
        return this;
    }

    public JdbcOutputFormatBuilder setJdbcDmlOptions(JdbcDmlOptions dmlOptions) {
        this.dmlOptions = dmlOptions;
        return this;
    }

    public JdbcOutputFormatBuilder setRowDataTypeInfo(TypeInformation<RowData> rowDataTypeInfo) {
        this.rowDataTypeInformation = rowDataTypeInfo;
        return this;
    }

    public JdbcOutputFormatBuilder setFieldDataTypes(DataType[] fieldDataTypes) {
        this.fieldDataTypes = fieldDataTypes;
        return this;
    }

    public JdbcOutputFormat<RowData, ?, ?> build() {
        checkNotNull(jdbcOptions, "jdbc options can not be null");
        checkNotNull(dmlOptions, "jdbc dml options can not be null");
        checkNotNull(executionOptions, "jdbc execution options can not be null");

        final LogicalType[] logicalTypes =
                Arrays.stream(fieldDataTypes)
                        .map(DataType::getLogicalType)
                        .toArray(LogicalType[]::new);
        if (dmlOptions.getKeyFields().isPresent() && dmlOptions.getKeyFields().get().length > 0) {
            // upsert query
            return new JdbcOutputFormat<>(
                    new SimpleJdbcConnectionProvider(jdbcOptions),
                    executionOptions,
                    ctx ->
                            createBufferReduceExecutor(
                                    dmlOptions, ctx, rowDataTypeInformation, logicalTypes),
                    JdbcOutputFormat.RecordExtractor.identity());
        } else {
            // append only query
            boolean bulkLoadEnable = dmlOptions.isBulkLoadEnable();
            String sql;
            if (bulkLoadEnable) {
                Optional<String> bulkLoadStatement =
                        dmlOptions
                                .getDialect()
                                .getBulkLoadStatement(dmlOptions.getSchemaName(),
                                        dmlOptions.getTableName(),
                                        dmlOptions.getFieldNames(),
                                        null);
                sql =
                        bulkLoadStatement.orElseGet(
                                () ->
                                        dmlOptions
                                                .getDialect()
                                                .getInsertIntoStatement(dmlOptions.getSchemaName(),
                                                        dmlOptions.getTableName(),
                                                        dmlOptions.getFieldNames()));
            } else {
                sql =
                        dmlOptions
                                .getDialect()
                                .getInsertIntoStatement(dmlOptions.getSchemaName(),
                                        dmlOptions.getTableName(), dmlOptions.getFieldNames());
            }
            return new JdbcOutputFormat<>(
                    new SimpleJdbcConnectionProvider(jdbcOptions),
                    executionOptions,
                    ctx ->
                            createSimpleBufferedExecutor(
                                    ctx,
                                    dmlOptions.getDialect(),
                                    dmlOptions.getSchemaName(),
                                    dmlOptions.getTableName(),
                                    dmlOptions.getFieldNames(),
                                    logicalTypes,
                                    sql,
                                    rowDataTypeInformation,
                                    dmlOptions.isInvertBitTypeData()),
                    JdbcOutputFormat.RecordExtractor.identity());
        }
    }

    private static JdbcBatchStatementExecutor<RowData> createBufferReduceExecutor(
            JdbcDmlOptions opt,
            RuntimeContext ctx,
            TypeInformation<RowData> rowDataTypeInfo,
            LogicalType[] fieldTypes) {
        checkArgument(opt.getKeyFields().isPresent());
        JdbcDialect dialect = opt.getDialect();
        String tableName = opt.getTableName();
        String[] pkNames = opt.getKeyFields().get();
        int[] pkFields =
                Arrays.stream(pkNames)
                        .mapToInt(Arrays.asList(opt.getFieldNames())::indexOf)
                        .toArray();
        LogicalType[] pkTypes =
                Arrays.stream(pkFields).mapToObj(f -> fieldTypes[f]).toArray(LogicalType[]::new);
        final TypeSerializer<RowData> typeSerializer =
                rowDataTypeInfo.createSerializer(ctx.getExecutionConfig());
        final Function<RowData, RowData> valueTransform =
                ctx.getExecutionConfig().isObjectReuseEnabled()
                        ? typeSerializer::copy
                        : Function.identity();

        return new TableBufferReducedStatementExecutor(
                createUpsertRowExecutor(
                        dialect,
                        opt.getSchemaName(),
                        tableName,
                        opt.getFieldNames(),
                        fieldTypes,
                        pkFields,
                        pkNames,
                        pkTypes,
                        opt),
                createDeleteExecutor(
                        dialect, opt.getSchemaName(), tableName, pkNames, pkTypes, opt.isInvertBitTypeData()),
                createRowKeyExtractor(fieldTypes, pkFields),
                valueTransform);
    }

    private static JdbcBatchStatementExecutor<RowData> createSimpleBufferedExecutor(
            RuntimeContext ctx,
            JdbcDialect dialect,
            String schemaName,
            String tableName,
            String[] fieldNames,
            LogicalType[] fieldTypes,
            String sql,
            TypeInformation<RowData> rowDataTypeInfo,
            boolean isInvertBitTypeData) {
        final TypeSerializer<RowData> typeSerializer =
                rowDataTypeInfo.createSerializer(ctx.getExecutionConfig());
        return new TableBufferedStatementExecutor(
                createSimpleRowExecutor(
                        dialect,schemaName, tableName, fieldNames, fieldTypes, sql, isInvertBitTypeData),
                ctx.getExecutionConfig().isObjectReuseEnabled()
                        ? typeSerializer::copy
                        : Function.identity());
    }

    private static JdbcBatchStatementExecutor<RowData> createUpsertRowExecutor(
            JdbcDialect dialect,
            String schemaName,
            String tableName,
            String[] fieldNames,
            LogicalType[] fieldTypes,
            int[] pkFields,
            String[] pkNames,
            LogicalType[] pkTypes,
            JdbcDmlOptions opt) {
        return (opt.isBulkLoadEnable()
                ? dialect.getBulkLoadStatement(schemaName,tableName, fieldNames, pkNames)
                : dialect.getUpsertStatement(schemaName,tableName, fieldNames, pkNames))
                .map(
                        sql ->
                                createSimpleRowExecutor(
                                        dialect,
                                        schemaName,
                                        tableName,
                                        fieldNames,
                                        fieldTypes,
                                        sql,
                                        opt.isInvertBitTypeData()))
                .orElseGet(
                        () ->
                                createInsertOrUpdateExecutor(
                                        dialect,
                                        schemaName,
                                        tableName,
                                        fieldNames,
                                        fieldTypes,
                                        pkFields,
                                        pkNames,
                                        pkTypes,
                                        opt.isBulkLoadEnable()));
    }

    private static JdbcBatchStatementExecutor<RowData> createDeleteExecutor(
            JdbcDialect dialect,
            String schemaName,
            String tableName,
            String[] pkNames,
            LogicalType[] pkTypes,
            boolean isInvertBitTypeData) {
        String deleteSql = dialect.getDeleteStatement(schemaName, tableName, pkNames);
        return createSimpleRowExecutor(
                dialect,schemaName, tableName, pkNames, pkTypes, deleteSql, isInvertBitTypeData);
    }

    private static JdbcBatchStatementExecutor<RowData> createSimpleRowExecutor(
            JdbcDialect dialect,
            String schemaName,
            String tableName,
            String[] fieldNames,
            LogicalType[] fieldTypes,
            final String sql,
            boolean isInvertBitTypeData) {
        final JdbcRowConverter rowConverter = dialect.getRowConverter(RowType.of(fieldTypes));
        return new TableSimpleStatementExecutor(
                connection ->
                        FieldNamedPreparedStatement.prepareStatement(
                                connection, sql, fieldNames,schemaName, tableName,isInvertBitTypeData),
                rowConverter);
    }

    private static JdbcBatchStatementExecutor<RowData> createInsertOrUpdateExecutor(
            JdbcDialect dialect,
            String schemaName,
            String tableName,
            String[] fieldNames,
            LogicalType[] fieldTypes,
            int[] pkFields,
            String[] pkNames,
            LogicalType[] pkTypes,
            boolean isInvertBitTypeData) {
        final String existStmt = dialect.getRowExistsStatement(schemaName,tableName, pkNames);
        final String insertStmt = dialect.getInsertIntoStatement(schemaName,tableName, fieldNames);
        final String updateStmt = dialect.getUpdateStatement(schemaName,tableName, fieldNames, pkNames);
        return new TableInsertOrUpdateStatementExecutor(
                connection ->
                        FieldNamedPreparedStatement.prepareStatement(
                                connection, existStmt, pkNames, schemaName, tableName,isInvertBitTypeData),
                connection ->
                        FieldNamedPreparedStatement.prepareStatement(
                                connection, insertStmt, fieldNames, schemaName, tableName,isInvertBitTypeData),
                connection ->
                        FieldNamedPreparedStatement.prepareStatement(
                                connection, updateStmt, fieldNames, schemaName, tableName,isInvertBitTypeData),
                dialect.getRowConverter(RowType.of(pkTypes)),
                dialect.getRowConverter(RowType.of(fieldTypes)),
                dialect.getRowConverter(RowType.of(fieldTypes)),
                createRowKeyExtractor(fieldTypes, pkFields));
    }

    private static Function<RowData, RowData> createRowKeyExtractor(
            LogicalType[] logicalTypes, int[] pkFields) {
        final RowData.FieldGetter[] fieldGetters = new RowData.FieldGetter[pkFields.length];
        for (int i = 0; i < pkFields.length; i++) {
            fieldGetters[i] = createFieldGetter(logicalTypes[pkFields[i]], pkFields[i]);
        }
        return row -> getPrimaryKey(row, fieldGetters);
    }

    private static RowData getPrimaryKey(RowData row, RowData.FieldGetter[] fieldGetters) {
        GenericRowData pkRow = new GenericRowData(fieldGetters.length);
        for (int i = 0; i < fieldGetters.length; i++) {
            pkRow.setField(i, fieldGetters[i].getFieldOrNull(row));
        }
        return pkRow;
    }
}
