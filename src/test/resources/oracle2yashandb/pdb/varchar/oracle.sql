create table TEST1(
                       ID01 VARCHAR2(20) PRIMARY KEY,
                       ID02 NVARCHAR2(20),
                       ID03 NUMBER(10),
                       ID04 FLOAT,
                       ID05 LONG
);


ALTER TABLE TEST1 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;


insert into TEST1 values(1,2,3,4,5);
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Normal String', 'Unicode NVARCHAR2', 1234567890, 12345.678, 'Long text data ...');
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('32', '', 0, 0, '');

INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Integer Boundary', NULL, 2147483647, 1234567890, NULL);

-- 小数边界值测试
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Float Boundary', NULL, NULL, 9999999999, NULL);

-- 空值测试
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Null Values', NULL, NULL, NULL, NULL);

-- 插入长文本数据
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Long Text', NULL, NULL, NULL, 'Very long text data ...');

-- 空值测试
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES ('Empty Long', NULL, NULL, NULL, '');

-- 超长文本插入（超过定义长度）
INSERT INTO TEST1 (ID01, ID02, ID03, ID04, ID05)
VALUES (
           'Long Text Ex',
           NULL,
           NULL,
           NULL,
           RPAD('C', 4000, 'C')
       );
