create table TEST4(
                      ID01 NUMBER PRIMARY KEY,
                      ID02 RAW(20),
                      ID03 LONG RAW
);



ALTER TABLE TEST4 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST4 values(1,'12','21');


