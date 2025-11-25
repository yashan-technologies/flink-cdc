## YashanDB Connector

YashanDB连接器允许从YashanDB数据库读取数据和写入数据。本文档描述了如何设置YashanDB连接器以对YashanDB数据库运行SQL查询。

## 版本兼容

| Connector Version | Flink Version       | YashanDB Version | YashanDB Jdbc Version | Java Version |
|-------------------|---------------------| ---------------- | --------------------- |--------------|
| 1.1.0             | 1.15                | 23.2及以上       | 1.6.0以及以上         | jdk11以及以上    |
| 1.2.0             | 1.16,1.17,1.18,1.19 | 23.2及以上       | 1.6.0以及以上         | jdk11以及以上    |
| 1.3.0             | 1.13                | 23.2及以上       | 1.6.0以及以上         | jdk11以及以上    |

## 依赖说明

 为了设置YashanDB 连接器，用户可以自行使用构建自动化工具（如Maven）将项目构建打包，也可向相关人员获取jar包，相关jar包如下：

- flink-connector-yashandb.jar
- yashandb-jdbc.jar

下载以上jar包，将其放在 `<FLINK_HOME>/lib/`.

## 设置YashanDB

为了让连接器能够正常运行，您需要为连接器的连接用户授予相关的权限。

### 权限授予

YashanDB CDC connector的连接用户需要相关权限，请授予以下权限保证任务能够正常运行：

```sql
GRANT CREATE SESSION TO username;
GRANT SELECT ANY TABLE TO username;
GRANT INSERT ANY TABLE TO username;
```

## 如何创建YashanDB 表

YashanDB 表可以定义如下：

```
-- register an YashanDB table 'products' in Flink SQL
Flink SQL> CREATE TABLE products (
     ID INT NOT NULL,
     NAME STRING,
     DESCRIPTION STRING,
     WEIGHT DECIMAL(10, 3),
     PRIMARY KEY(id) NOT ENFORCED
     ) WITH (
     'connector' = 'yashandb',
     'url' = 'jdbc:yasdb://192.168.3.216:1665/test',
     'port' = '1688',
     'username' = 'flinkuser',
     'password' = 'flinkpw',
     'schema-name' = 'inventory',
     'table-name' = 'products');
  
-- 查看 YashanDB 表中的数据
Flink SQL> SELECT * FROM products;
```

## Connector Options

| Option                     | Required | Default | Type     | Description                                                  |
| -------------------------- | -------- | ------- | -------- | ------------------------------------------------------------ |
| connector                  | required | (none)  | String   | 指定要使用的连接器，这里应该是“yashandb”。                   |
| username                   | required | (none)  | String   | YashanDB数据库的连接用户名                                   |
| password                   | required | (none)  | String   | YashanDB数据库的连接用户的登录密码                           |
| schema-name                | required | (none)  | String   | YashanDB数据库的schema名称                                   |
| table-name                 | required | (none)  | String   | YashanDB数据库的table名称                                    |
| url                        | optional | (none)  | String   | YashanDB JDBC 数据库 url。                                   |
| sink.buffer-flush.max-rows | optional | 100     | Integer  | flush 前缓存记录的最大值，可以设置为 `'0'` 来禁用它。        |
| sink.buffer-flush.interval | optional | 1s      | Duration | flush 间隔时间，超过该时间后异步线程将 flush 数据。可以设置为 `'0'` 来禁用它。注意, 为了完全异步地处理缓存的 flush 事件，可以将 `'sink.buffer-flush.max-rows'` 设置为 `'0'` 并配置适当的 flush 时间间隔。 |
| sink.max-retries           | optional | 3       | Integer  | 写入记录到数据库失败后的最大重试次数。                       |
| sink.parallelism           | optional | (none)  | Integer  | 用于定义 JDBC sink 算子的并行度。默认情况下，并行度是由框架决定：使用与上游链式算子相同的并行度。 |
| bulk-load-enable           | optional | false   | boolean  | 是否开启bulkload插入模式，选择true，原本的普通插入变成bulkInsert，原本的upsert插入变成bulkupsert, 支持情况可参考：[hint \| YashanDB Doc (yasdb.com)](https://cod-doc.yasdb.com/yashandb/23.2/zh/开发手册/SQL参考手册/通用SQL语法/hint.html#bulkload) |
| invert-bit-type-data       | optional | true    | boolean  | 默认为true 为true 则反转BIT类型的BYTE数组（兼容MySQL2YashanDB由于BIT数据类型的大小端的差异） 为false 则不反转，如果其他数据库作为源，且BIT数据类型的大小端跟YashanDB相同可使用该参数 |
| scan.partition.column      | optional | (none)  | String   | 用于将输入进行分区的列名。请参阅下面的[分区扫描](https://nightlies.apache.org/flink/flink-docs-release-1.17/zh/docs/connectors/table/jdbc/#分区扫描)部分了解更多详情。 |
| scan.partition.num         | optional | (none)  | Integer  | 分区数。                                                     |
| scan.partition.lower-bound | optional | (none)  | Integer  | 第一个分区的最小值。                                         |
| scan.partition.upper-bound | optional | (none)  | Integer  | 最后一个分区的最大值。                                       |

## 限制说明

- flink connector YashanDB不对时间类型的时区进行处理，如果遇到时区问题导致时间差异，可参考官网：[通用FAQ | Apache Flink CDC](https://nightlies.apache.org/flink/flink-cdc-docs-master/zh/docs/faq/faq/#q2-使用-mysql-cdc增量阶段读取出来的-timestamp-字段时区相差8小时怎么回事呢)

## 特性

### 键处理

当写入数据到外部数据库时，Flink 会使用 DDL 中定义的主键。如果定义了主键，则连接器将以 upsert 模式工作，否则连接器将以 append 模式工作。

在 upsert 模式下，connector将根据主键判断插入新行或者更新已存在的行，这种方式可以确保幂等性。为了确保输出结果是符合预期的，推荐为表定义主键并且确保主键是底层数据库中表的唯一键或主键。在 append 模式下，connector 会把所有记录解释为 INSERT 消息，如果违反了底层数据库中主键或者唯一约束，INSERT 插入可能会失败。

有关 PRIMARY KEY 语法的更多详细信息，请参见 [CREATE TABLE DDL](https://nightlies.apache.org/flink/flink-docs-release-1.17/zh/docs/dev/table/sql/create/#create-table)。

### 分区扫描

- 分区扫描参考文档：[JDBC | Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.17/zh/docs/connectors/table/jdbc/#分区扫描)

### 幂等写入

如果在 DDL 中定义了主键，JDBC sink 将使用 upsert 语义而不是普通的 INSERT 语句。upsert 语义指的是如果底层数据库中存在违反唯一性约束，则原子地添加新行或更新现有行，这种方式确保了幂等性。

如果出现故障，Flink 作业会从上次成功的 checkpoint 恢复并重新处理，这可能导致在恢复过程中重复处理消息。强烈推荐使用 upsert 模式，因为如果需要重复处理记录，它有助于避免违反数据库主键约束和产生重复数据。

除了故障恢复场景外，数据源（kafka topic）也可能随着时间的推移自然地包含多个具有相同主键的记录，这使得 upsert 模式是用户期待的。

### BulkLoad模式

为提高YashanDB的LSC表的写入性能，本连接器提供bulkload模式，可通过”bulk-load-enable“设置开启，该模式仅支持YashanDB的LSC表的写入。将此选项设置为true，原本的普通insert变成bulkInsert，原本的upsert插入变成bulkupsert, 支持情况可参考：[hint | YashanDB Doc (yasdb.com)](https://cod-doc.yasdb.com/yashandb/23.2/zh/开发手册/SQL参考手册/通用SQL语法/hint.html#bulkload)。

## 数据类型映射

| YashanDB type          | Flink SQL type |
| ---------------------- | -------------- |
| TINYINT                | TINYINT        |
| SMALLINT               | SMALLINT       |
| INT                    | INT            |
| BIGINT                 | BIGINT         |
| FLOAT                  | FLOAT          |
| DOUBLE                 | DOUBLE         |
| NUMBER                 | DECIMAL        |
| BIT                    | bytes          |
| BOOLEAN                | BOOLEAN        |
| DATE                   | TIMESTAMP      |
| TIME                   | TIME           |
| TIMESTAMP              | TIMESTAMP      |
| INTERVAL YEAR TO MONTH | BIGINT         |
| INTERVAL DAY TO SECOND | BIGINT         |
| CHAR                   | STRING         |
| VARCHAR                | STRING         |
| NCHAR                  | STRING         |
| NVARCHAR               | STRING         |
| BLOB                   | bytes          |
| CLOB                   | STRING         |
| NCLOB                  | STRING         |
| RAW                    | bytes          |
| ROWID                  | STRING         |
| UROWID                 | bytes          |

