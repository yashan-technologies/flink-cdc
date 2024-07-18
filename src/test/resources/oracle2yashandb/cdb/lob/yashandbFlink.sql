create table Y_TEST5(
                       ID01 DECIMAL ,
                       ID02 STRING,
                       ID03 STRING ,
                       ID04 bytes,
                        ID05 STRING,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST5'
                                      )