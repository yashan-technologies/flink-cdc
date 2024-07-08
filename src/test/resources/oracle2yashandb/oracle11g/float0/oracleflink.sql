create table O_TEST2(
                         ID01 FLOAT ,
                         ID02 DOUBLE,
                         ID03 DOUBLE PRECISION,
                         ID04 DECIMAL(10),PRIMARY KEY(ID01) NOT ENFORCED
) with(
                          'connector' = 'oracle-cdc',
                          'hostname' = '%s',
                          'port' = '%s',
                          'username' = '%s',
                          'password' = '%s',
                          'database-name' = '%s',
                          'schema-name' = '%s',
                          'table-name' = 'TEST2',
                          'debezium.lob.enabled' = 'true',
                          'debezium.log.mining.continuous.mine' = 'true',
                          'debezium.log.mining.strategy' = 'online_catalog'
                          );