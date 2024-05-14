package com.sics.flink.connector.yashandb.dialect.yashandb;

import com.sics.flink.connector.yashandb.dialect.JdbcDialect;
import com.sics.flink.connector.yashandb.dialect.JdbcDialectFactory;

/** Factory for {@link YashandbDialect}. */
public class YashandbDialectFactory implements JdbcDialectFactory {
    @Override
    public boolean acceptsURL(String url) {
        return url.startsWith("jdbc:yasdb:");
    }

    @Override
    public JdbcDialect create() {
        return new YashandbDialect();
    }
}
