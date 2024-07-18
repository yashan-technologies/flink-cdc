create table O_TEST4(
                       ID01 DECIMAL ,
                       ID02 bytes,
                       ID03 bytes, PRIMARY KEY(ID01) NOT ENFORCED
) with(
                          'connector' = 'oracle-cdc',
                          'hostname' = '%s',
                          'port' = '%s',
                          'username' = '%s',
                          'password' = '%s',
                          'database-name' = '%s',
                          'schema-name' = '%s',
                          'table-name' = 'TEST4',
                          'debezium.lob.enabled' = 'true',
                          'debezium.log.mining.continuous.mine' = 'true',
                          'debezium.log.mining.strategy' = 'online_catalog'
                          );