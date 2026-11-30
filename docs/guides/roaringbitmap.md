# RoaringBitmap 批量写入指南

## 能力边界

Scala 和 Python 都能将位图中的整数 ID 流式转换为批次写入。它们不是同一个 API 契约：

| SDK | 位图类型 | 默认 batch size | 默认并行度 | 返回值 | 自动建表 |
| --- | --- | --- | --- | --- | --- |
| Scala | `org.roaringbitmap.RoaringBitmap` | `1000` | `4` | `(database, table, count)` | 是 |
| Python | `pyroaring.BitMap` | `10000` | `1` | `(count, duration_ms)` | 否 |

支持批量写入的引擎是 Doris、ClickHouse、MySQL 和 PostgreSQL。Hive 明确拒绝批量写入。
ClickHouse 不提供事务回滚保证。

默认值以当前源码签名为准。Scala 源码、注释和本文统一为 `batchSize=1000`。

## Scala API

```scala
def insertRoaringBitmapAsync(
  engine: Engine,
  database: String,
  tableName: String,
  bitmap: org.roaringbitmap.RoaringBitmap,
  batchSize: Int = 1000,
  parallelism: Int = 4
)(implicit ec: ExecutionContext): Future[(String, String, Long)]
```

方法先调用 `createTableAsync` 创建或复用 ID 表，再写入位图值。

```scala
import com.portofino.unifiedquery.connector.DorisEngine
import com.portofino.unifiedquery.utils.EngineUtils
import org.roaringbitmap.RoaringBitmap

import scala.concurrent.ExecutionContext.Implicits.global
import scala.util.{Failure, Success}

val bitmap = new RoaringBitmap()
(1 to 10000).foreach(bitmap.add)

val insertFuture = EngineUtils.insertRoaringBitmapAsync(
  DorisEngine,
  "application",
  "active_user_ids",
  bitmap
)

insertFuture.onComplete {
  case Success((database, table, count)) =>
    println(s"Inserted $count rows into $database.$table")
  case Failure(error) =>
    error.printStackTrace()
}
```

同步边界必须解构三元组：

```scala
import scala.concurrent.Await
import scala.concurrent.duration._

val (database, table, insertedCount) = Await.result(insertFuture, 10.minutes)
```

不要写成 `case Success(count)` 后把 `count` 当作数字；它实际是整个三元组。

## Python API

```python
def insert_roaring_bitmap(
    database: str,
    table_name: str,
    bitmap,
    batch_size: int = 10000,
    parallelism: int = 1,
) -> tuple[int, float]
```

目标表必须已经存在并包含 `id` 列：

```python
from pyroaring import BitMap

bitmap = BitMap(range(1, 10001))

inserted, duration_ms = connector.insert_roaring_bitmap(
    "application",
    "active_user_ids",
    bitmap,
)
```

空位图返回 `(0, 0.0)`。Python 方法复用 `insert_batch`，并行任务各自借用连接。

## 批次和并行度

`batchSize`/`batch_size` 必须大于零，并行度必须大于零。没有适用于所有数据库和网络环境的固定
最优值；调整时考虑：

- 数据库单批语句或 packet 限制；
- pool 容量与其他业务并发；
- 单行编码大小；
- 网络延迟和服务端写入吞吐；
- 失败后的业务重试和幂等策略。

先以默认值验证正确性，再依据同一环境的可追踪测试日志调整。本文不提供未经留档的固定吞吐量
或耗时结论。

## 事务和失败语义

- Doris、MySQL、PostgreSQL 按当前 engine capability 使用事务；
- ClickHouse 不开启 JDBC 事务，部分批次成功后失败时可能保留已写入数据；
- Hive 在连接数据库前即拒绝批量写入；
- 并行写入的失败会终止汇总，但已经提交的批次不能统一假设可回滚。

因此业务方应明确：

- 目标表是否为空表、临时表或允许重复；
- 是否需要写入批次 ID 或去重键；
- 重试前如何识别已经成功的记录；
- 是否在成功后按 cardinality 或业务主键验证结果。

## 表结构

Scala 快捷方法默认创建 ID 表；若业务需要分区、特定 engine、索引、TTL 或副本设置，应先通过
受审查的 DDL 建表，再确认 `createTableAsync` 对已存在表的复用语义不会修改结构。

Python 从不自动创建目标表，应先调用适用引擎的 `create_table` 或运维 DDL。不要把 database、
table 或 column 直接拼接自外部输入。

## 资源管理

- Scala 方法通过现有 `ConnectionPools` 借还连接；应用关闭时调用 `EngineUtils.closeAllPools()`；
- Python 普通调用会在方法内借还连接；应用关闭时显式关闭全局或自有 `ConnectionPools`；
- 并行度不能超过数据库和 pool 可承受范围；
- 不在错误日志中输出完整数据、密码或连接串。

## 验证建议

每个独立行为应验证：

- 空位图；
- 小数据集和非整批尾部；
- 非法 batch size/parallelism；
- Hive 拒绝路径；
- 成功计数与位图 cardinality；
- 失败时资源归还和目标表状态。

真实数据库行为必须使用对应基础设施测试。长耗时套件只按测试计划运行一次，不因文档修改重跑。

## 相关文档

- [Scala API](../api/scala-api.md)
- [Python API](../api/python-api.md)
- [连接池指南](connection-pool.md)
- [兼容矩阵](../compatibility-matrix.md)
