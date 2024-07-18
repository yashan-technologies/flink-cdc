create table TEST5(
                      ID01 NUMBER PRIMARY KEY,
                      ID02 CLOB,
                      ID03 NCLOB,
                      ID04 BLOB,
                      ID05  CLOB CONSTRAINT ensure_json CHECK (ID05 IS JSON)
);


ALTER TABLE TEST5 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST5 values(1,2,'2','12','{}');


