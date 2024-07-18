create table O_TEST3(
                        ID01 TIMESTAMP ,
                        ID02 TIMESTAMP, PRIMARY KEY(ID01) NOT ENFORCED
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
      'table-name' = 'TEST3',
      'debezium.log.mining.strategy' = 'online_catalog'
      );