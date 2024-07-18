create table O_TEST5(
                       ID01 DECIMAL ,
                       ID02 STRING,
                       ID03 STRING,
                       ID04 bytes,
                       ID05 STRING, PRIMARY KEY(ID01) NOT ENFORCED
) with(
      'connector' = 'oracle-cdc',
      'url' = '%s',
      'hostname' = '%s',
      'port' = '%s',
      'username' = '%s',
      'password' = '%s',
      'database-name' = '%s',
    'debezium.database.pdb.name' = '%s',
      'schema-name' = '%s',
      'table-name' = 'TEST5',
    'debezium.lob.enabled' = 'true'
--       'debezium.log.mining.strategy' = 'online_catalog'
  );