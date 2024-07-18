create table TEST6(
                      ID01 NUMBER  PRIMARY KEY,
                      ID03 TIMESTAMP(9) WITH LOCAL TIME ZONE
);



ALTER TABLE TEST6 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
INSERT INTO TEST6 (ID01, ID03)
VALUES (2, TIMESTAMP '1970-01-01 00:00:00');


insert into TEST6 values(1,current_timestamp  );
insert into TEST6 values(3,TIMESTAMP '0001-02-02 00:00:00.00 UTC'  );
insert into TEST6 values(4,TIMESTAMP '9999-12-31 23:59:59.99 UTC' );


