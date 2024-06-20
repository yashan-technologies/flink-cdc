create table YASHANDB_INTEGER_TYPES_TABLE(
                                    NUMBER_COL DECIMAL,
                                    INTEGER_COL INTEGER,
                                    SMALLINT_COL SMALLINT, PRIMARY KEY(NUMBER_COL) NOT ENFORCED
) with (
   'connector' = 'yashandb',
   'url' = '%s',
   'username' = '%s',
   'password' = '%s',
   'schema-name' = '%s',
   'table-name' = 'INTEGER_TYPES_TABLE'
                                      )