CREATE TABLE TEST3 (
                        ID01 DATE PRIMARY KEY,
                        ID02 TIMESTAMP
);
ALTER TABLE TEST3 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

insert into TEST3 values(current_date ,current_timestamp );


