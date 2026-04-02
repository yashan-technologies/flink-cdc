create table Y_TEST1(
                       ID01 STRING ,
                       ID02 STRING,
                       ID03 DECIMAL(10) ,
                       ID04 FLOAT,
                        ID05 STRING,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb-cdc',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST1'
                                      )