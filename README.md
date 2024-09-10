## YashanDB Connector For Apache Flink

此连接器支持通过Apache Flink从YashanDB读取增量数据和全量数据，以及写入YashanDB.

## 文档说明

有关Flink connector YashanDB 快照版本中的新功能，请参阅此文档。

 [docs](./docs).

## 编译构建

先决条件：

- Unix-like environment (we use Linux, Mac OS X)
- Git
- Maven (we recommend version 3.8.6)
- Java 11

```
git clone https://git.yasdb.com/cod-noah/yas-flink-connector.git
cd flink-connector-YashanDB
mvn clean package -DskipTests
```
生成的jar可以在相应模块的target目录中找到。

## LICENSE

The connector is under the [Apache License 2.0](LICENSE.txt).

