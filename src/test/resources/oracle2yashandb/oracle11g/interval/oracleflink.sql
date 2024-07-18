create table O_TEST7(
                       ID01 DECIMAL ,
                       ID02 BIGINT,
                       ID03 BIGINT, PRIMARY KEY(ID01) NOT ENFORCED
) with(
                          'connector' = 'oracle-cdc',
                          'hostname' = '%s',
                          'port' = '%s',
                          'username' = '%s',
                          'password' = '%s',
                          'database-name' = '%s',
                          'schema-name' = '%s',
                          'table-name' = 'TEST7',
                          'debezium.lob.enabled' = 'true',
                          'debezium.log.mining.continuous.mine' = 'true',
                          'debezium.log.mining.strategy' = 'online_catalog'
                          );