create table INTEGER_TYPES_TABLE(
    NUMBER_COL DECIMAL,
    INTEGER_COL INTEGER,
    SMALLINT_COL SMALLINT, PRIMARY KEY(NUMBER_COL) NOT ENFORCED
) with(
      'connector' = 'oracle-cdc',
      'hostname' = '%s',
      'port' = '%s',
      'username' = '%s',
      'password' = '%s',
      'database-name' = '%s',
      'schema-name' = '%s',
      'table-name' = 'INTEGER_TYPES_TABLE',
      'debezium.log.mining.strategy' = 'online_catalog'
  );