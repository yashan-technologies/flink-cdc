## YashanDB CDC Connector

YashanDB CDC连接器允许从YashanDB数据库读取快照数据和增量数据。本文档描述了如何设置YashanDB数据库，YashanDB CDC连接器，以对YashanDB数据库进行捕获变更事件。

## 版本兼容

| Connector Version | Flink Version       | YashanDB Version                   | YashanDB Jdbc Version                    | Java Version  |
| ----------------- | ------------------- | ---------------------------------- | ---------------------------------------- | ------------- |
| 1.1.0             | 1.15                | 支持YashanDB YStream的YashanDB版本 | 支持YashanDB YStream的YashanDB Jdbc 版本 | jdk11以及以上 |
| 1.2.0             | 1.16,1.17,1.18,1.19 | 支持YashanDB YStream的YashanDB版本 | 支持YashanDB YStream的YashanDB Jdbc 版本 | jdk11以及以上 |
| 1.3.0             | 1.13                | 支持YashanDB YStream的YashanDB版本       | 支持YashanDB YStream的YashanDB Jdbc 版本         | jdk11以及以上     |



## 依赖说明

 为了设置YashanDB CDC连接器，用户可以自行使用构建自动化工具（如Maven）将项目构建打包，也可向相关人员获取jar包，相关jar包如下：

- flink-connector-yashandb.jar
- Ystream-vxx.xx.xx.jar
- yashandb-jdbc.jar

下载以上三个jar包，将其放在 `<FLINK_HOME>/lib/`. 

> Flink 安装部署教程参考：[First steps | Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#first-steps)

## 设置YashanDB

为了让连接器能够正常运行并且监视表的相关信息变化，您需要开启YashanDB数据库的归档日志，并且为连接器的连接用户授予相关的权限。

### 1. 配置Ystream内存池

增量数据依赖YashanDB的YStream实时获取YashanDB的已提交数据。

当您使用YashanDB作为源使用含增量同步的任务时，您需要首先在YashanDB上为YStream分配内存池，如下：

```sql
ALTER SYSTEM SET STREAM_POOL_SIZE = streamPoolSize;
```

**Note:** 更多Ystream信息请参考：[YStream参考手册 | YashanDB Doc (yasdb.com)](https://cod-doc.yasdb.com/yashandb/23.2/zh/开发手册/YStream参考手册/00YStream参考手册.html)

### 2. 开启归档日志

读取增量数据变更需要开启附加日志，当您需要监听库下全部对象时（包含新增对象），可开全库附加日志，方式如下：

```sql
ALTER DATABASE ADD SUPPLEMENTAL LOG TABLE TYPE (HEAP);
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;
```

当您仅需要监听某些表时，可开启表级附加日志，方式如下：

```sql
ALTER TABLE tablename ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;
```

### 3. 权限授予

YashanDB CDC connector的连接用户需要相关权限，请授予以下权限保证任务能够正常运行：

```sql
GRANT CREATE SESSION TO username;
GRANT SELECT ON V_$DATABASE TO username;
GRANT SELECT ON V_$TRANSACTION TO username;
GRANT SELECT ON V_$YSTREAM_SERVER TO username;
GRANT FLASHBACK ANY TABLE TO username; 
GRANT SELECT ANY TABLE TO username;
GRANT YSTREAM_CAPTURE TO username;
GRANT SELECT ON DBA_YSTREAM_PARAMETERS TO username;
```

## 如何创建一个YashanDB CDC表

YashanDB CDC表可以定义如下：

```
-- register an YashanDB table 'products' in Flink SQL
Flink SQL> CREATE TABLE products (
     ID INT NOT NULL,
     NAME STRING,
     DESCRIPTION STRING,
     WEIGHT DECIMAL(10, 3),
     PRIMARY KEY(id) NOT ENFORCED
     ) WITH (
     'connector' = 'yashandb-cdc',
     'hostname' = 'localhost',
     'port' = '1688',
     'username' = 'flinkuser',
     'password' = 'flinkpw',
     'ystream.serverName'='server1',
     'schema-name' = 'inventory',
     'table-name' = 'products');
  
-- read snapshot and redo logs from products table
Flink SQL> SELECT * FROM products;
```

## Connector Options

| Option                                     | Required | Default | Type    | Description                                                  |
| ------------------------------------------ | -------- | ------- | ------- | ------------------------------------------------------------ |
| connector                                  | required | (none)  | String  | 指定要使用的连接器，这里应该是“yashandb-cdc”。               |
| hostname                                   | required | (none)  | String  | YashanDB数据库服务的IP地址或者hostname                       |
| port                                       | required | (none)  | Integer | YashanDB数据库服务的端口                                     |
| username                                   | required | (none)  | String  | YashanDB数据库的连接用户名                                   |
| password                                   | required | (none)  | String  | YashanDB数据库的连接用户的登录密码                           |
| schema-name                                | required | (none)  | String  | YashanDB数据库的schema名称                                   |
| table-name                                 | required | (none)  | String  | YashanDB数据库的table名称                                    |
| url                                        | optional | (none)  | String  | YashanDB数据库的Jdbc url，如果不设置此选项，会根据hostname和port生成jdbc url，您可以使用url来覆盖自动生成的url. |
| scan.startup.mode                          | optional | initial | String  | YashanDB CDC 的启动模式， 可选"initial" and "latest-offset". |
| scan.incremental.snapshot.chunk.size       | optional | 8096    | Integer | 表快照的块大小（行数），在读取表的快照时，捕获的表被拆分为多个块。 |
| scan.snapshot.fetch.size                   | optional | 1024    | Integer | 读取表快照时每次轮询的最大获取大小。                         |
| connect.max-retries                        | optional | 3       | Integer | 连接器应重试构建YashanDB数据库服务器连接的最大重试次数       |
| connection.pool.size                       | optional | 20      | Integer | 连接池大小。                                                 |
| scan.incremental.snapshot.chunk.key-column | optional | (none)  | String  | 表快照的块键，在读取表快照时，捕获的表被块键拆分为多个块。默认情况下，块键为“ROWID”。此列必须是主键的列 |
| ystream.serverName                         | required | (none)  | String  | 需要填唯一的值，不要与其他任务冲突。连接器会根据名称自动创建相应的Ystream 服务，从而进行增量数据读取。 |
| ystream.parallel                           | optional | 4       | Integer | Redo解析线程并发数，提高解析线程并发数可以提升性能但会消耗更多资源，请合理配置该值 |
| ystream.txnAgeSpillThreshold               | optional | 600     | Integer | LCR溢出触发的时间阈值，单位为秒。解析过程中，若某个事务长时间不提交，等待时间超过该值时该事务所有LCR会溢出到系统表进行持久化并释放内存，此类LCR所对应的日志无需再被重复解析，用户可自行按需清理归档日志。 |
| ystream.txnLcrSpillThreshold               | optional | 128M    | String  | LCR溢出触发的内存占用阈值，单位为字节。解析过程中，若某个事务所占内存超过该值，该事务所有LCR会溢出到系统表进行持久化并释放内存，此类LCR所对应的日志无需再被重复解析，用户可自行按需清理归档日志 |
| ystream.checkpointInterval                 | optional | 3       | Integer | Checkpoint执行的间隔，单位为秒。每次Checkpoint会在系统表持久化最新的重启恢复点。客户端设置最新的applied position后，需要等待一个Checkpoint间隔才能被数据库感知 |
| ystream.queueSize                          | optional | 128     | Integer | 异步队列容纳LCR的大小，YStream客户端启用2条异步队列，以分级处理数据提高吞吐 |
| ystream.pollTimeout                        | optional | 10      | Integer | YStream客户端从队列中获取数据的最长阻塞时间，单位为秒        |
| ystream.clientResponseTimeout              | optional | 60      | Integer | YStream客户端等待服务端响应的最长超时时间，单位为秒          |

**Note:** 更多Ystream选项相关说明请参考：

[YStream客户端使用介绍 | YashanDB Doc (yasdb.com)](https://cod-doc.yasdb.com/yashandb/23.2/zh/开发手册/YStream参考手册/YStream客户端使用介绍.html#连接ystream服务端)

[DBMS_YSTREAM_ADM | YashanDB Doc (yasdb.com)](https://cod-doc.yasdb.com/yashandb/23.2/zh/开发手册/PL参考手册/内置高级包/DBMS_YSTREAM_ADM.html#set-parameter)

## 限制说明

- 不支持数据类型：JSON，XMLTYPE，自定义数据类型，ST_GEOMETRY，BOX2D。
- 带lob数据类型的无主键表：受限于Ystream，无主键表的update dml和delete dml 的lob值会丢失。
- 不支持增量DDL。
- 如果使用flink stream api , 不支持一个任务一万张表以上。
- 受限于Ystream的服务限制32个，flink的任务只能同时运行32个。

## 特性

### Exactly-Once Processing

YashanDB CDC connector 首先读取快照阶段，然后再精确一致性读取变更数据事件，即使中途中发生任务失败，依赖flink的checkpoint或者savepoint也会从失败点位或者指定点位进行重新拉取增量任务。

### 启动读取位置

通过配置选项"scan.startup.mode"来设置连接器的启动模式，可选以下两种：

- initial（default）: 先启动全量快照读取，再启动增量读取redo log捕获更改事件。
- latest-offset：不启动快照读取，直接从当前日志点位增量读取redo log捕获更改事件。

### 单线程增量读取

YashanDB CDC 增量源无法并行读取，因为只能一个任务可以接收更改事件。

### DataStream Source

YashanDB CDC连接器也可以是DataStream源, 可参考以下：

```java
import com.sics.flink.connector.yashandb.config.StartupOptions;
import com.sics.flink.connector.yashandb.internal.options.YstreamOptions;
import com.sics.flink.connector.yashandb.source.YashanDBIncrementalSource;
import com.sics.flink.connector.yashandb.source.cdc.deserialization.JsonYstreamDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class TestYashanDBCdc {
  public static void main(String[] args) throws Exception {
    ReadableConfig config = new Configuration();

    YashanDBIncrementalSource<String> source =
        YashanDBIncrementalSource.<String>newBuilder()
            .hostname("hostname")
            .port(1688)
            .fetchSize(1024)
            .schemaList("TEST")
            .startupOptions(StartupOptions.initial())
            .deserializer(new JsonYstreamDeserializationSchema())
            .username("username")
            .password("password")
            .tableList("TEST1.TAB01")
            .ystreamOptions(YstreamOptions.defaultOption) // ystream option
            .ystreamServerName("server1")
            .build();
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

    env.fromSource(source, WatermarkStrategy.noWatermarks(), "yashandb source")
        .setParallelism(4)
        .print()
        .setParallelism(1);
    env.execute("Print yashadnb Snapshot + RedoLog");
  }
}
```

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

## 常见问题

### Q1: 为啥运行yashandb-cdc需要YStream依赖？

yashandb-cdc内部使用了YashanDB的YStream来捕获增量数据信息，yashandb-cdc依赖包不包含YStream依赖，需要用户自行手动拉取YStream依赖放入flink的lib目录下。

### Q2: 为啥运行yashandb-cdc报错”YashanDB YStream serverName 'server'  has existed in database,  Please enter a non-existent option 'ystream.serverName' in V_$YSTREAM_SERVER.“？

yashandb-cdc会根据用户填写的选项”ystream.serverName“，首次启动时会自动创建YashanDB数据库的Ystream服务，如果数据库中已经存在该YStream服务，会导致任务创建失败，请更换独一无二的”ystream.serverName“。如果使用savepoint启动，yashandb-cdc会复用上次创建的YStream服务重新从上一个数据点位拉取任务。如果用户重新开启新的cdc任务，用户需要重新换新的唯一的”ystream.serverName“。请用户保证每个任务有自己独一无二的”ystream.serverName“，并且任务已经不再使用了，请自行在数据库中删除相应的YStream服务，删除语句参考如下：

```sql
EXEC DBMS_YSTREAM_ADM.STOP('ystream_server');

EXEC DBMS_YSTREAM_ADM.DROP('ystream_server');
```

### Q3: 为啥运行yashandb-cdc报错”The number of YStream server in the database has reached 32, and YashanDB's YStream server supports a maximum of 32. Please manually execute 'EXEC DBMS_YSTREAM_ADM.DROP('ystream_server')' to delete the YStream server in' select * from V_$YSTREAM_SERVER'“？

YashanDB数据库中的YStream服务过多了，请执行”select * from V_$YSTREAM_SERVER“查看存在的YStream服务，将未使用的YStream server 手动删除掉。