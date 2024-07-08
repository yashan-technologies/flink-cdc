create table Y_TEST3(
                       ID01 TIMESTAMP ,
                       ID02 TIMESTAMP,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST3'
                                      )