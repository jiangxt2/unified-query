# HiveServer2 元数据

三种语言 SDK 的 Hive 直连元数据统一通过 HiveServer2 获取，不直接读取 Hive Metastore 的
MySQL/PostgreSQL 后端数据库：

- Scala/Java 复用现有 Hive JDBC 连接池并调用 `DatabaseMetaData`；
- Python 复用现有 Hive connector，通过 HiveServer2 metadata operation 获取 schema、表和列；
- Go 使用现有 GoHive/Thrift transport 调用 HiveServer2 CLI Service metadata operation。

统一入口由各端 metadata factory 根据 `engine=hive` 创建并持有连接资源。调用方使用与其他引擎
一致的 Catalog → Schema → Table → Column API；省略 `includeSystemSchemas` 时包含服务端实际返回的
系统库，显式传 `false` 时过滤 `sys` 和 `information_schema`。HiveServer2 当前不提供整库权限判定，
权限字段保持未知；分区枚举保留 `UNAVAILABLE` 语义。

HiveServer2 服务端自身仍可使用 Hive Metastore 保存元数据；该服务端内部依赖不属于 SDK 的元数据来源。
