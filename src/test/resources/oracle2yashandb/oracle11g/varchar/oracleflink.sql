create table O_TEST1(
                       ID01 STRING ,
                       ID02 STRING,
                       ID03 DECIMAL(10) ,
                       ID04 FLOAT ,
                       ID05 STRING, PRIMARY KEY(ID01) NOT ENFORCED
) with(
      'connector' = 'oracle-cdc',
      'hostname' = '%s',
      'port' = '%s',
      'username' = '%s',
      'password' = '%s',
      'database-name' = '%s',
      'schema-name' = '%s',
      'table-name' = 'TEST1',
      'debezium.lob.enabled' = 'true',
      'debezium.log.mining.continuous.mine' = 'true',
      'debezium.log.mining.strategy' = 'online_catalog'
      );