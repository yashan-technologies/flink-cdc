create table Y_TEST8(
                       ID01 DECIMAL ,
                       ID03 TIMESTAMP ,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST8'
                                      )