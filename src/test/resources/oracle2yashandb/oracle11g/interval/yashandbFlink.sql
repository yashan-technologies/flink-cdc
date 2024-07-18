create table Y_TEST7(
                       ID01 DECIMAL ,
                       ID02 BIGINT,
                       ID03 BIGINT,PRIMARY KEY(ID01) NOT ENFORCED
) with(
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'TEST7'
                                      )