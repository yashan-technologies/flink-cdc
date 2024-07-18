create table O_TEST5(
                       ID01 DECIMAL ,
                       ID02 STRING,
                       ID03 STRING,
                       ID04 bytes,
                       ID05 STRING, PRIMARY KEY(ID01) NOT ENFORCED
) with(
      'connector' = 'oracle-cdc',
      'hostname' = '%s',
      'port' = '%s',
      'username' = '%s',
      'password' = '%s',
      'database-name' = '%s',
      'schema-name' = '%s',
      'table-name' = 'TEST5',
    'debezium.lob.enabled' = 'true',
    'debezium.log.mining.flush.table.name' = 'TEST0001',
--     'debezium.log.mining.continuous.mine' = 'true',
      'debezium.log.mining.strategy' = 'online_catalog'
  );