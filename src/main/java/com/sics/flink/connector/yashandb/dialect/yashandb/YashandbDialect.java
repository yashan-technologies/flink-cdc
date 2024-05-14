package com.sics.flink.connector.yashandb.dialect.yashandb;

import com.sics.flink.connector.yashandb.converter.JdbcRowConverter;
import com.sics.flink.connector.yashandb.dialect.AbstractDialect;
import com.sics.flink.connector.yashandb.internal.converter.YashandbRowConverter;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** JDBC dialect for Yashandb. */
public class YashandbDialect extends AbstractDialect {

    private static final long serialVersionUID = 1L;

    // Define MAX/MIN precision of TIMESTAMP type
    private static final int MAX_TIMESTAMP_PRECISION = 6;
    private static final int MIN_TIMESTAMP_PRECISION = 1;

    // Define MAX/MIN precision of DECIMAL type
    private static final int MAX_DECIMAL_PRECISION = 65;
    private static final int MIN_DECIMAL_PRECISION = 1;

    @Override
    public Set<LogicalTypeRoot> supportedTypes() {
        return EnumSet.of(
                LogicalTypeRoot.CHAR,
                LogicalTypeRoot.VARCHAR,
                LogicalTypeRoot.BOOLEAN,
                LogicalTypeRoot.VARBINARY,
                LogicalTypeRoot.DECIMAL,
                LogicalTypeRoot.TINYINT,
                LogicalTypeRoot.SMALLINT,
                LogicalTypeRoot.INTEGER,
                LogicalTypeRoot.BIGINT,
                LogicalTypeRoot.FLOAT,
                LogicalTypeRoot.DOUBLE,
                LogicalTypeRoot.DATE,
                LogicalTypeRoot.TIME_WITHOUT_TIME_ZONE,
                LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
                LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
                LogicalTypeRoot.ARRAY);
    }

    @Override
    public String dialectName() {
        return "Yashandb";
    }

    @Override
    public JdbcRowConverter getRowConverter(RowType rowType) {
        return new YashandbRowConverter(rowType);
    }

    @Override
    public String getLimitClause(long limit) {
        return "LIMIT " + limit;
    }

    @Override
    public Optional<String> defaultDriverName() {
        return Optional.of("com.yashandb.jdbc.Driver");
    }

    @Override
    public String quoteIdentifier(String identifier) {
        if (identifier.contains(".")) {
            return identifier;
        } else if (identifier.charAt(0) == '"'
                && identifier.charAt(identifier.length() - 1) == '"') {
            return identifier;
        } else {
            return "\"" + identifier + "\"";
        }
    }

    @Override
    public Optional<String> getUpsertStatement(
            String tableName, String[] fieldNames, String[] uniqueKeyFields) {

        //        String sourceFields =
        //                Arrays.stream(fieldNames)
        //                        .map(f -> ":" + f + " " + quoteIdentifier(f))
        //                        .collect(Collectors.joining(", "));
        //
        //        String onClause =
        //                Arrays.stream(uniqueKeyFields)
        //                        .map(f -> "t." + quoteIdentifier(f) + "=s." + quoteIdentifier(f))
        //                        .collect(Collectors.joining(" and "));
        //
        //        final Set<String> uniqueKeyFieldsSet =
        //                Arrays.stream(uniqueKeyFields).collect(Collectors.toSet());
        //        String updateClause =
        //                Arrays.stream(fieldNames)
        //                        .filter(f -> !uniqueKeyFieldsSet.contains(f))
        //                        .map(f -> "t." + quoteIdentifier(f) + "=s." + quoteIdentifier(f))
        //                        .collect(Collectors.joining(", "));
        //
        //        String insertFields =
        //                Arrays.stream(fieldNames)
        //                        .map(this::quoteIdentifier)
        //                        .collect(Collectors.joining(", "));
        //
        //        String valuesClause =
        //                Arrays.stream(fieldNames)
        //                        .map(f -> "s." + quoteIdentifier(f))
        //                        .collect(Collectors.joining(", "));
        //
        //        // if we can't divide schema and table-name is risky to call
        // quoteIdentifier(tableName)
        //        // for example [tbo].[sometable] is ok but [tbo.sometable] is not
        //        String mergeQuery =
        //                " MERGE INTO "
        //                        + tableName
        //                        + " t "
        //                        + " USING (SELECT "
        //                        + sourceFields
        //                        + " FROM DUAL) s "
        //                        + " ON ("
        //                        + onClause
        //                        + ") "
        //                        + " WHEN MATCHED THEN UPDATE SET "
        //                        + updateClause
        //                        + " WHEN NOT MATCHED THEN INSERT ("
        //                        + insertFields
        //                        + ")"
        //                        + " VALUES ("
        //                        + valuesClause
        //                        + ")";
        //
        //        return Optional.of(mergeQuery);
        Set<String> uniqueKeySet = new HashSet<>(Arrays.asList(uniqueKeyFields));
        String insertPart = getInsertIntoStatement(tableName, fieldNames);
        String updateSetClause =
                Arrays.stream(fieldNames)
                        .filter(s -> !uniqueKeySet.contains(s))
                        .map(name -> quoteIdentifier(name) + " = :" + name)
                        .collect(Collectors.joining(", "));
        // 全主键使用纯insert
        if (updateSetClause.length() == 0) {
            return Optional.of(insertPart);
        }
        return Optional.of(insertPart + " ON DUPLICATE KEY UPDATE " + updateSetClause);
        //        String updateClause =
        //                Arrays.stream(fieldNames)
        //                        .map(f -> quoteIdentifier(f) + "=VALUES(" + quoteIdentifier(f) +
        // ")")
        //                        .collect(Collectors.joining(", "));
        //        return Optional.of(
        //                getInsertIntoStatement(tableName, fieldNames)
        //                        + " ON DUPLICATE KEY UPDATE "
        //                        + updateClause);
    }

    @Override
    public Optional<String> getBulkLoadStatement(
            String tableName, String[] fieldNames, String[] uniqueKeyFields) {
        String columns =
                Arrays.stream(fieldNames)
                        .map(this::quoteIdentifier)
                        .collect(Collectors.joining(", "));
        String placeholders =
                Arrays.stream(fieldNames).map(f -> ":" + f).collect(Collectors.joining(", "));
        return Optional.of(
                "INSERT /*+ BULKLOAD DEDUPLICATE */ INTO "
                        + quoteIdentifier(tableName)
                        + "("
                        + columns
                        + ")"
                        + " VALUES ("
                        + placeholders
                        + ")");
    }

    @Override
    public Optional<Range> decimalPrecisionRange() {
        return Optional.of(Range.of(MIN_DECIMAL_PRECISION, MAX_DECIMAL_PRECISION));
    }

    @Override
    public Optional<Range> timestampPrecisionRange() {
        return Optional.of(Range.of(MIN_TIMESTAMP_PRECISION, MAX_TIMESTAMP_PRECISION));
    }
}
