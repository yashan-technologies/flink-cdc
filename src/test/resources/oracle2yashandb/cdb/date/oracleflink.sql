create table O_TEST3(
                        ID01 TIMESTAMP ,
                        ID02 TIMESTAMP, PRIMARY KEY(ID01) NOT ENFORCED
) with(
      'connector' = 'oracle-cdc',
      'hostname' = '%s',
      'port' = '%s',
      'username' = '%s',
      'password' = '%s',
      'database-name' = '%s',
      'schema-name' = '%s',
      'table-name' = 'TEST3',
--                           'debezium.lob.enabled' = 'true',
--                           'debezium.log.mining.flush.table.name' = 'TEST0001',
--                           'debezium.log.mining.continuous.mine' = 'true',
                          'debezium.log.mining.strategy' = 'online_catalog'
                          );