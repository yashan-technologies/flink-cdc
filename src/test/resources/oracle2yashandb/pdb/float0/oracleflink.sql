create table O_TEST2(
                         ID01 FLOAT ,
                         ID02 DOUBLE,
                         ID03 DOUBLE PRECISION,
                         ID04 DECIMAL(10),PRIMARY KEY(ID01) NOT ENFORCED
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
      'table-name' = 'TEST2',
      'debezium.log.mining.strategy' = 'online_catalog'
      );