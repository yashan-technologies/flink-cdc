create table O_TEST4(
                       ID01 DECIMAL ,
                       ID02 bytes,
                       ID03 bytes, PRIMARY KEY(ID01) NOT ENFORCED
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
      'table-name' = 'TEST4',
      'debezium.log.mining.strategy' = 'online_catalog'
  );