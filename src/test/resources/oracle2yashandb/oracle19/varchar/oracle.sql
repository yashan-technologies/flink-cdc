create table TEST1(
                       ID01 VARCHAR2(20) PRIMARY KEY,
                       ID02 NVARCHAR2(20),
                       ID03 NUMBER(10),
                       ID04 FLOAT,
                       ID05 LONG
);


ALTER TABLE TEST1 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST1 values(1,2,3,4,5);


