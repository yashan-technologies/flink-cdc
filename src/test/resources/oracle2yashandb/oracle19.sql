CREATE TABLE INTEGER_TYPES_TABLE (
                                     NUMBER_COL NUMBER(10, 2) primary key,
                                     INTEGER_COL INTEGER,
                                     SMALLINT_COL SMALLINT
);
ALTER TABLE INTEGER_TYPES_TABLE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into INTEGER_TYPES_TABLE values(1,2,3);


