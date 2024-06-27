create table O_TEST8(
                       ID01 DECIMAL ,
                       ID03 TIMESTAMP , PRIMARY KEY(ID01) NOT ENFORCED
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
      'table-name' = 'TEST8',
      'debezium.log.mining.strategy' = 'online_catalog'
  );