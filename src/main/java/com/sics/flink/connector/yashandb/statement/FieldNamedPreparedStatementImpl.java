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

package com.sics.flink.connector.yashandb.statement;

import com.sics.flink.connector.yashandb.constant.Constant;
import com.yashandb.jdbc.YasConnection;
import com.yashandb.jdbc.YasStatement;

import javax.annotation.Nonnull;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Simple implementation of {@link FieldNamedPreparedStatement}. */
public class FieldNamedPreparedStatementImpl implements FieldNamedPreparedStatement {

    private final PreparedStatement statement;
    private final int[][] indexMapping;
    private final Set<Integer> bitColumnIndex;
    private final boolean isInvertBitTypeData;
    private final Map<Integer, String> indexUDTTypeMap;

    private FieldNamedPreparedStatementImpl(
            PreparedStatement statement,
            int[][] indexMapping,
            Set<Integer> bitColumnIndex,
            boolean isInvertBitTypeData,
            Map<Integer, String> indexUDTTypeMap) {
        this.statement = statement;
        this.indexMapping = indexMapping;
        this.bitColumnIndex = bitColumnIndex;
        this.isInvertBitTypeData = isInvertBitTypeData;
        this.indexUDTTypeMap = indexUDTTypeMap;
    }

    @Override
    public void clearParameters() throws SQLException {
        statement.clearParameters();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        return statement.executeQuery();
    }

    @Override
    public void addBatch() throws SQLException {
        statement.addBatch();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        return statement.executeBatch();
    }

    @Override
    public void setNull(int fieldIndex, int sqlType) throws SQLException {
        if (indexUDTTypeMap.containsKey(fieldIndex)) {
            java.sql.Array array =
                    ((YasConnection) statement.getConnection())
                            .createArray(this.indexUDTTypeMap.get(fieldIndex), null);
            for (int index : indexMapping[fieldIndex]) {
                statement.setArray(index, array);
            }
        } else {
            for (int index : indexMapping[fieldIndex]) {
                statement.setNull(index, sqlType);
            }
        }
    }

    @Override
    public void setBoolean(int fieldIndex, boolean x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setBoolean(index, x);
        }
    }

    @Override
    public void setByte(int fieldIndex, byte x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setByte(index, x);
        }
    }

    @Override
    public void setShort(int fieldIndex, short x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setShort(index, x);
        }
    }

    @Override
    public void setInt(int fieldIndex, int x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setInt(index, x);
        }
    }

    @Override
    public void setLong(int fieldIndex, long x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setLong(index, x);
        }
    }

    @Override
    public void setFloat(int fieldIndex, float x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setFloat(index, x);
        }
    }

    @Override
    public void setDouble(int fieldIndex, double x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setDouble(index, x);
        }
    }

    @Override
    public void setBigDecimal(int fieldIndex, BigDecimal x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setBigDecimal(index, x);
        }
    }

    @Override
    public void setString(int fieldIndex, String x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setString(index, x);
        }
    }

    @Override
    public void setBytes(int fieldIndex, byte[] x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            if (bitColumnIndex.contains(fieldIndex)) {
                byte[] bytes8 = new byte[8];
                if (isInvertBitTypeData) {
                    for (int i = 0; i < x.length; i++) {
                        bytes8[8 - i - 1] = x[i];
                    }
                } else {
                    for (int i = 0; i < x.length; i++) {
                        bytes8[8 - i - 1] = x[x.length - i - 1];
                    }
                }
                ByteBuffer buffer = ByteBuffer.wrap(bytes8);
                statement.setLong(index, buffer.getLong());
            } else {
                statement.setBytes(index, x);
            }
        }
    }

    @Override
    public void setDate(int fieldIndex, Date x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setDate(index, x);
        }
    }

    @Override
    public void setTime(int fieldIndex, Time x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setTime(index, x);
        }
    }

    @Override
    public void setTimestamp(int fieldIndex, Timestamp x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setTimestamp(index, x);
        }
    }

    @Override
    public void setObject(int fieldIndex, Object x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setObject(index, x);
        }
    }

    @Override
    public void setArray(int fieldIndex, Array x) throws SQLException {
        for (int index : indexMapping[fieldIndex]) {
            statement.setArray(index, x);
        }
    }

    @Override
    public void close() throws SQLException {
        statement.close();
    }

    // ----------------------------------------------------------------------------------------

    public static FieldNamedPreparedStatement prepareStatement(
            Connection connection,
            String sql,
            String[] fieldNames,
            String additionalPredicates,
            int numberOfDynamicParams,String tableMame,boolean isInvertBitTypeData)
            throws SQLException {

        checkNotNull(connection, "connection must not be null.");
        checkNotNull(sql, "sql must not be null.");
        checkNotNull(fieldNames, "fieldNames must not be null.");
        // For YashanDB query bit column name, due to the difference in large and small end.
        // between Yashan's bit type data and MySQL's bit type data.
        Set<Integer> bitColumnIndex = getBitColumnIndex(connection, tableMame, fieldNames);


            if (sql.contains("?")) {
            throw new IllegalArgumentException("SQL statement must not contain ? character.");
        }
        sql = sql + additionalPredicates;

        HashMap<String, List<Integer>> parameterMap = new HashMap<>();
        String parsedSQL = parseNamedStatement(sql, parameterMap);

        // currently, the statements must contain all the field parameters
        final int parameterMapSize = parameterMap.size();
        final int fieldNamesLength = fieldNames.length;
        checkArgument(
                parameterMapSize == fieldNamesLength,
                "Expected "
                        + fieldNamesLength
                        + " fields, but the parsing found "
                        + parameterMapSize);
        int[][] indexMapping = new int[fieldNamesLength + numberOfDynamicParams][];
        int numberOfNameBasedParams = 0;
        for (int i = 0; i < fieldNamesLength; i++) {
            String fieldName = fieldNames[i];
            checkArgument(
                    parameterMap.containsKey(fieldName),
                    fieldName + " doesn't exist in the parameters of SQL statement: " + sql);
            indexMapping[i] = parameterMap.get(fieldName).stream().mapToInt(v -> v).toArray();
            numberOfNameBasedParams += parameterMap.get(fieldName).size();
        }
        for (int i = 0; i < numberOfDynamicParams; ++i) {
            // FieldNamedPreparedStatement is 0-based, however, PreparedStatement is 1-based
            indexMapping[i + fieldNamesLength] = new int[] {i + numberOfNameBasedParams + 1};
        }
        PreparedStatement preparedStatement = connection.prepareStatement(parsedSQL);
        if (sql.contains("BULKLOAD DEDUPLICATE") && preparedStatement instanceof YasStatement) {
            ((YasStatement) preparedStatement).setIsBatchError(true);
        }

        return new FieldNamedPreparedStatementImpl(
                connection.prepareStatement(parsedSQL), indexMapping,bitColumnIndex,
                isInvertBitTypeData,getIndexUDTTypeMap(connection, tableMame, fieldNames));
    }

    @Override
    public Map<Integer, String> getIndexUDTTypeMap() {
        return this.indexUDTTypeMap;
    }

    @Override
    public PreparedStatement getPreparedStatement() {
        return this.statement;
    }

    private static @Nonnull
    Map<Integer, String> getIndexUDTTypeMap(
            Connection connection, String tableName, String[] fieldNames) throws SQLException {
        if (!Constant.YASHANDB_DRIVER.equals(connection.getMetaData().getDriverName())) {
            return new HashMap<>();
        }
        if (tableName == null) {
            return new HashMap<>();
        }
        String[] split = tableName.split("\\.");
        String schema;
        String table;
        if (split.length > 1) {
            schema = split[0];
            table = split[1];
        } else {
            schema = connection.getSchema();
            table = split[0];
        }
        Map<Integer, String> indexUDTTypeMap = new HashMap<>();
        Map<String, String> columnUDTTypeMap = new HashMap<>();
        if (schema.charAt(0) == Constant.QUOTE_CHAR
                && schema.charAt(schema.length() - 1) == Constant.QUOTE_CHAR) {
            schema = schema.substring(1, schema.length() - 1);
        }

        if (table.charAt(0) == Constant.QUOTE_CHAR
                && table.charAt(table.length() - 1) == Constant.QUOTE_CHAR) {
            table = table.substring(1, table.length() - 1);
        }
        try (Statement statement = connection.createStatement();
             ResultSet resultSet =
                     statement.executeQuery(
                             String.format(Constant.QUERY_UDT_TYPE_SQL, schema, table))) {
            while (resultSet.next()) {
                String columnName = resultSet.getString(1);
                String typeName = resultSet.getString(2);
                String typeOwnerName = resultSet.getString(3);
                if (typeOwnerName != null) {
                    columnUDTTypeMap.put(columnName, typeOwnerName + "." + typeName);
                }
            }
        }
        for (int i = 0; i < fieldNames.length; i++) {
            String fieldName = fieldNames[i];
            if (columnUDTTypeMap.containsKey(fieldName)) {
                indexUDTTypeMap.put(i, columnUDTTypeMap.get(fieldName));
            }
        }
        return indexUDTTypeMap;
    }

    /**
     * Get bit column index set.
     *
     * @param connection connection
     * @param tableName table name ,eg: schema1.table1, or table1.
     * @return bit column index set
     */
    private static @Nonnull Set<Integer> getBitColumnIndex(
            Connection connection, String tableName, String[] fieldNames) throws SQLException {
        // 不是YashanDB Jdbc 就直接返回
        if (!Constant.YASHANDB_DRIVER.equals(connection.getMetaData().getDriverName())) {
            return new HashSet<>();
        }
        if (tableName == null) {
            return new HashSet<>();
        }
        String[] split = tableName.split("\\.");
        String schema;
        String table;
        if (split.length > 1) {
            schema = split[0];
            table = split[1];
        } else {
            schema = connection.getSchema();
            table = split[0];
        }
        Set<Integer> bitColumnIndex = new HashSet<>();
        Set<String> bitColumnName = new HashSet<>();
        if (schema.charAt(0) == Constant.QUOTE_CHAR
                && schema.charAt(schema.length() - 1) == Constant.QUOTE_CHAR) {
            schema = schema.substring(1, schema.length() - 1);
        }

        if (table.charAt(0) == Constant.QUOTE_CHAR
                && table.charAt(table.length() - 1) == Constant.QUOTE_CHAR) {
            table = table.substring(1, table.length() - 1);
        }
        try (ResultSet resultSet = connection.getMetaData().getColumns("", schema, table, null)) {
            while (resultSet.next()) {
                String columnName = resultSet.getString("COLUMN_NAME");
                String typeName = resultSet.getString("TYPE_NAME");
                if (Objects.equals(typeName, "BIT")) {
                    bitColumnName.add(columnName);
                }
            }
        }
        for (int i = 0; i < fieldNames.length; i++) {
            String fieldName = fieldNames[i];
            if (bitColumnName.contains(fieldName)) {
                bitColumnIndex.add(i);
            }
        }
        return bitColumnIndex;
    }

    /**
     * Parses a sql with named parameters. The parameter-index mappings are put into the map, and
     * the parsed sql is returned.
     *
     * @param sql sql to parse
     * @param paramMap map to hold parameter-index mappings
     * @return the parsed sql
     */
    public static String parseNamedStatement(String sql, Map<String, List<Integer>> paramMap) {
        StringBuilder parsedSql = new StringBuilder();
        int fieldIndex = 1; // SQL statement parameter index starts from 1
        int length = sql.length();
        for (int i = 0; i < length; i++) {
            char c = sql.charAt(i);
            if (':' == c) {
                int j = i + 1;
                while (j < length && Character.isJavaIdentifierPart(sql.charAt(j))) {
                    j++;
                }
                String parameterName = sql.substring(i + 1, j);
                checkArgument(
                        !parameterName.isEmpty(),
                        "Named parameters in SQL statement must not be empty.");
                paramMap.computeIfAbsent(parameterName, n -> new ArrayList<>()).add(fieldIndex);
                fieldIndex++;
                i = j - 1;
                parsedSql.append('?');
            } else {
                parsedSql.append(c);
            }
        }
        return parsedSql.toString();
    }
}
