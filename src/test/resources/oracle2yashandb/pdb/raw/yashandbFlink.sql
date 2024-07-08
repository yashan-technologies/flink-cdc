create table Y_TEST4(
                       ID01 DECIMAL ,
                       ID02 bytes,
                       ID03 bytes ,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST4'
                                      )