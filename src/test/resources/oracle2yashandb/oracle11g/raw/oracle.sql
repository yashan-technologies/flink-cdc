create table TEST4(
                      ID01 NUMBER PRIMARY KEY,
                      ID02 RAW(20),
                      ID03 LONG RAW
);



ALTER TABLE TEST4 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

INSERT INTO TEST4 (ID01, ID02, ID03)
VALUES (2, NULL, NULL);

insert into TEST4 values(1,'12','21');


