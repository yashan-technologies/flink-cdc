create table TEST2(
                       ID01 BINARY_FLOAT PRIMARY KEY,
                       ID02 BINARY_DOUBLE,
                       ID03 DOUBLE PRECISION,
                       ID04 DECIMAL(10)
);

ALTER TABLE TEST2 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST2 values(1,2,3,4);

