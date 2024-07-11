create table O_TEST6(
                       ID01 DECIMAL ,
                       ID03 TIMESTAMP(9) , PRIMARY KEY(ID01) NOT ENFORCED
) with(
                          'connector' = 'oracle-cdc',
                          'hostname' = '%s',
                          'port' = '%s',
                          'username' = '%s',
                          'password' = '%s',
                          'database-name' = '%s',
                          'schema-name' = '%s',
                          'table-name' = 'TEST6',
                          'debezium.lob.enabled' = 'true',
                          'debezium.log.mining.continuous.mine' = 'true',
                          'debezium.log.mining.strategy' = 'online_catalog'
                          );