create table Y_TEST2(
                         ID01 FLOAT ,
                         ID02 DOUBLE,
                         ID03 DOUBLE ,
                         ID04 DECIMAL(10), PRIMARY KEY(ID01) NOT ENFORCED
) with(
      'connector' = 'yashandb',
      'url' = '%s',
      'username' = '%s',
      'password' = '%s',
      'schema-name' = '%s',
      'table-name' = 'TEST2'
      )