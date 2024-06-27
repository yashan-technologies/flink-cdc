create table TEST6(
                      ID01 NUMBER  PRIMARY KEY,
                      ID03 TIMESTAMP WITH LOCAL TIME ZONE
);



ALTER TABLE TEST6 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST6 values(1,current_timestamp  );


