# Unified Query 兼容矩阵

## 适用范围

本文档定义当前代码基线的真实环境验收边界。未列入并通过真实 IT 的版本、认证或部署方式不声明
支持，不能只凭驱动理论兼容或单元测试外推。

## 工具链

| 组件 | 基线 |
|---|---|
| JVM | OpenJDK 11（本机验收为 Homebrew 11.0.31） |
| Scala | 2.13.12 |
| Java 字节码 | Java 11 |
| Python | 3.12 |
| Go | go.mod 声明的 Go 1.21 |

Maven 验收显式设置 `JAVA_HOME`。系统默认 Java 不作为本机是否具备可用 JDK 的判断依据。

## 服务与版本矩阵

| 服务 | 版本 | 验收用途 |
|---|---|---|
| Doris | 3.0.6.2 | JVM/Python 数据查询与三端元数据 |
| ClickHouse | 23.3.22.3 | 默认集成测试基线；三端 native 直连元数据、低权限账号兼容性 |
| ClickHouse | 24.8.14.39 | 三端 native 直连元数据、低权限账号兼容性 |
| ClickHouse | 26.8.1.2041 | 三端 native 直连元数据、低权限账号兼容性 |
| MySQL | 8.4.10 | JVM/Python 查询与三端 MySQL 元数据；仅作为真实 Hive 测试环境的服务端 Metastore 后端，SDK 不直连该后端读取 Hive 元数据 |
| PostgreSQL | 16.14 | JVM/Python 查询与三端元数据 |
| Hive | 3.1.3 | JVM/Python 数据查询与 Scala/Python/Go HiveServer2 结构化元数据 |
| OpenLDAP | 2.4.57 | HiveServer2 用户名密码认证；镜像 `osixia/openldap:1.5.0` |
| Gravitino | 1.2.0 | 元数据优先读取与故障回退 |

仓库根 `it-versions.json` 是三端 IT 的唯一版本来源，容器不得使用浮动标签。每个真实 IT
启动后还要通过 SQL、API 或 CLI 校验实际服务版本。本次真实 Hive 运行时基线只声明 3.1.3；
Hive 4.x 真实 IT 不属于当前验收范围，不能从协议类型存在外推服务端兼容声明。

ClickHouse 元数据兼容测试使用 `scripts/ci_clickhouse_metadata.sh`：每次对一个全新的、
允许创建测试账号的隔离服务，指定 `UQ_CLICKHOUSE_COMPAT_HOST`、`UQ_CLICKHOUSE_COMPAT_PORT`、
`UQ_CLICKHOUSE_COMPAT_ISOLATED=1` 和 `UQ_CLICKHOUSE_COMPAT_COMPONENT`（`clickhouse_legacy`、
`clickhouse_24_8`、`clickhouse` 或 `clickhouse_26_8`）。如管理账号不是无密码的 `default`，通过 `UQ_CLICKHOUSE_COMPAT_ADMIN_USER` 和
`UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD` 提供。非 CI 环境还需提供一个不存在的
`UQ_CLICKHOUSE_COMPAT_STATE_FILE`，记录本次成功创建的测试资源。入口在创建测试样本前校验实际版本，
然后各运行一次 Go、Python 和 Scala 直连元数据用例；成功或失败时仅清理该状态文件记录的测试库和账号。
服务、Python 依赖、Go、Java 11 和 Maven 由调用方提供；每个组件需使用新的隔离服务。

## 驱动与连接

| 链路 | 实现 |
|---|---|
| JVM → ClickHouse | 普通操作使用 `clickhouse-jdbc` 0.7.1（HTTP）或 `mysql-connector-j` 8.4.0（MySQL wire）；metadata direct 使用 `clickhouse-native-jdbc-shaded` 2.7.1（native）+ HikariCP |
| JVM → MySQL | `mysql-connector-j` 8.4.0 + 现有 HikariCP |
| JVM → PostgreSQL | PostgreSQL JDBC 42.7.3 + 现有 HikariCP |
| JVM → HiveServer2 | 官方 `HiveDriver`；standalone JDBC 版本由 `hive.jdbc.version` 选择 |
| Python → MySQL | `mysql-connector-python` + 现有 pool |
| Python → ClickHouse | `clickhouse-connect`（HTTP）、`clickhouse-driver`（native）或 `mysql-connector-python`（MySQL wire）+ 协议对应 pool |
| Python → PostgreSQL | 可选 `psycopg` + 现有 pool |
| Python → HiveServer2 | 可选 `impyla` + 现有 `BaseConnector` |
| Scala → Hive metadata | 官方 `HiveDriver` 的 JDBC metadata operation + 现有 HikariCP |
| Python → Hive metadata | 固定 Impyla 0.24.x 的 TCLI metadata operation + 现有 Hive pool |
| Go → Hive metadata | GoHive v1.8.0 生成 TCLI 类型 + Apache Thrift v0.18.1；不提供业务查询 |
| Go → ClickHouse | `clickhouse-go/v2` v2.23.2（native），由 metadata factory 创建和关闭 pool |
| Go → MySQL/Doris | `go-sql-driver/mysql` v1.7.1，由 metadata factory 创建和关闭 pool |
| Go → PostgreSQL | `lib/pq` v1.10.9，由 metadata factory 创建和关闭 pool |

JVM 的 PostgreSQL `queryIterator` 使用 JDBC server-side cursor，因此在迭代器耗尽或显式
关闭前会保持一个只用于该查询的事务。调用方必须及时关闭迭代器，避免长时间持有数据库
快照；这一点是 PostgreSQL 流式读取的驱动语义，不影响普通非流式查询。

JVM 核心 fat JAR 不合入 Hive standalone JDBC。`HiveConfig` 默认驱动类是
`org.apache.hive.jdbc.HiveDriver`；`-Phive -Dhive.jdbc.version=<version>` 只为构建和 IT
提供可选驱动，profile 默认值是 3.1.3，以匹配真实服务端基线并保持 JDK 11 可加载。
部署方自带的旧版 standalone JAR 与宿主依赖冲突时，才显式配置
`com.portofino.unifiedquery.connector.IsolatedHiveDriver`；默认不走自定义加载器。
Python `hive` extra 使用 Impyla 的结构化 operation；高层 schema helper 会丢失 comment、nullable
和 ordinal，并会丢弃失败 TStatus 的 `sqlState/infoMessages`，因此实现对 OpenSession、GetSchemas、
GetTables 和 GetColumns 都保留同一连接的底层 TCLI 响应，并由固定版本契约测试锁定。Hive 3.1.3
可能在非空结果批次上返回 `hasMoreRows=false`，Python 和 Go provider 均继续读取到空终止批次，避免
截断多批结果。Hive 3.1.3 的空终止列还可能携带一个值为零的 null bitmap 字节；Go 只对零行列
接受这一精确填充，非零或多余填充仍按映射错误处理。Go 根 module 使用通过 Go 1.21 门禁的
GoHive/Thrift 依赖，只组合公开生成类型与 transport，不包装其私有高层连接状态。Go 模块显式选择
`golang.org/x/net v0.33.0`，避免回落到 GoHive 的旧传递版本；该版本仍在 Go 1.21 门禁内验证。

### HiveServer2 用户名密码认证

Scala、Python 和 Go 客户端只公开 `PLAIN/NOSASL`，不公开 `LDAP` 客户端枚举：

- `PLAIN` 提交用户名密码；HiveServer2 根据 `hive.server2.authentication` 决定由 LDAP、
  CUSTOM、PAM 或 NONE 校验；
- `NOSASL` 只连接服务端明确配置的无 SASL 端点；
- 认证失败后不探测服务端模式，也不自动降级到 `NOSASL`；
- binary 密码传输使用 SASL PLAIN，HTTP 模式使用 HTTP Basic；是否强制 TLS 由部署安全策略决定；
- 元数据 Resolver 公共配置不暴露 CA 文件、证书校验开关或 truststore，普通 Hive 查询连接器可以
  独立使用部署环境提供的 TLS 信任材料。

Scala 保留原有 PLAIN 默认 JDBC 行为，Python 保留原有 `NOSASL` 默认值，避免破坏旧配置。
新部署必须显式设置与服务端匹配的 `PLAIN` 或 `NOSASL`。真实 IT 使用相同 PLAIN 客户端配置
连接 Hive 3.1.3 的 LDAP 端点，并验证正确、错误和缺失凭据；需要 TLS 的普通查询链路另行验证
其信任材料。

外部 Hive 兼容 IT 使用 `UQ_HIVE_HOST`、`UQ_HIVE_HS2_PORT` 指向已有环境；用户名、密码和默认
database 分别可由 `UQ_HIVE_USERNAME`、`UQ_HIVE_PASSWORD`、`UQ_HIVE_DATABASE` 指定。JVM 可用
`UQ_HIVE_JDBC_DRIVER_CLASS` 显式选择旧版隔离驱动。

## HiveServer2 元数据

三端只调用 `GetSchemas`、`GetTables`、`GetColumns`，不执行 `SHOW`/`DESCRIBE` 文本解析，也不连接
metastore database。schema/table pattern 按 Hive 3.1.3 的反斜杠转义规则构造，并在客户端做精确
后过滤。table type、table/column comment、原生类型和 ordinal 原样来自结构化结果；column default
固定为 `null`。SQL NULL 或 `columnNullableUnknown` 以 `nullable=true` 加
`properties.hiveNullable=unknown` 传递。

裸 `DECIMAL` 按 Hive 3.1.3 的默认限定符映射为 `DECIMAL(10,0)`；带显式限定符的 decimal 使用
同一 `GetColumns` 行的 `COLUMN_SIZE`、`DECIMAL_DIGITS`。Scala/Python 沿用项目严格标识符
校验且长度上限为 128；Go 为保持既有 metadata provider 兼容性继续接受 `-`、`$`、`.` 和数字
开头名称，不额外设置客户端长度上限。三端只对各自允许进入 TCLI/JDBC pattern 的字符进行必要
转义，随后都执行精确结果匹配；转义字符集合不要求逐字相同。

HiveServer2 不提供当前身份的整库读写判定，六个库级权限字段保持 `null`；分区枚举返回
`UNAVAILABLE`。SDK 不提供直接读取 metastore database 的 provider、配置或装配路径。

## SQL 资源与裁剪预估

Scala/Java 和 Python 对 ClickHouse 25.3.2.39、Doris 3.0.6.2 提供结构化计划级预估。
MySQL、PostgreSQL、HiveServer2 和 Go 不提供该能力。

| 引擎 | 预执行信息 | 明确限制 |
| --- | --- | --- |
| ClickHouse | MergeTree 预计读取 Rows、索引/分区 Parts 或 Granules | 不是结果行数；重复表扫描无法关联时返回 `SCAN_ESTIMATE_CORRELATION_UNAVAILABLE`；表达式子查询只做安全拓扑分析 |
| Doris | 分区/Tablet 裁剪、优化器 plan cardinality | 全局列统计缺失时所有 cardinality 为空；节点级负 cardinality 哨兵也映射为空；即使统计可用也不保证接近实际结果 |

ClickHouse 资源预估的协议边界：

- JVM：HTTP/JDBC 路径已验证；native 沿用同一 JDBC 执行契约；MySQL wire 因 Connector/J 8.4 与 ClickHouse 25.3 compatibility interface 不兼容而在建池前显式拒绝；
- Python：native 和 MySQL wire 参数化预估已通过真实 IT；HTTP 复用现有 clickhouse-connect 查询与参数绑定路径。

预估入口不执行原始完整查询，不触发 EXPLAIN ANALYZE 或 Doris Profile，不返回预计耗时和预计
物理读取字节。Distributed ClickHouse 无法证明集群总读取量时返回
`DISTRIBUTED_ESTIMATE_PARTIAL`。普通查询目标为秒级响应，但不声明硬 SLA。

## 系统库枚举

`ListSchemas/listSchemas/list_schemas` 省略系统库参数或显式传 `true` 时返回当前身份通过当前
来源实际可见的全部 database/schema，不合成服务端未返回对象；显式传 `false` 时使用下表规则。
名称匹配不区分大小写：

| 引擎 | `false` 时过滤 | 依据与版本边界 |
|---|---|---|
| ClickHouse | `system`、`information_schema`、`_temporary_and_external_tables` | `system` 和 `INFORMATION_SCHEMA` 是官方系统数据库；锁定版本的 `SHOW DATABASES` 也返回临时/外部表内部库。见 [System Tables](https://clickhouse.com/docs/reference/system-tables/overview)、[INFORMATION_SCHEMA](https://clickhouse.com/docs/reference/system-tables/information_schema) 与 [SHOW DATABASES](https://clickhouse.com/docs/reference/statements/show#show-databases) |
| Doris | `information_schema`、`mysql`、`__internal_schema` | Doris 3.x 将三者定义为内置系统数据库；枚举使用 ``SHOW DATABASES FROM `internal``` 并由服务端按身份过滤。见 [System Tables Overview](https://doris.apache.org/docs/3.x/admin-manual/system-tables/overview/) 与 [SHOW DATABASES](https://doris.apache.org/docs/3.x/sql-manual/sql-statements/database/SHOW-DATABASES/) |
| MySQL | `information_schema`、`mysql`、`performance_schema`、`sys` | MySQL 8.4 标准系统 schema；本基线不声明 NDB `ndbinfo`。见 [MySQL Data Directory](https://dev.mysql.com/doc/refman/8.4/en/data-directory.html) 与 [mysql System Schema](https://dev.mysql.com/doc/refman/8.4/en/system-schema.html) |
| PostgreSQL | `information_schema` 和全部 `pg_` 前缀 schema | PostgreSQL 保留 `pg_` 前缀供系统用途，覆盖 `pg_catalog`、`pg_toast`、`pg_temp_*`、`pg_toast_temp_*`。见 [Schemas](https://www.postgresql.org/docs/current/ddl-schemas.html) 与 [Information Schema](https://www.postgresql.org/docs/current/information-schema.html) |
| HiveServer2 | `sys`、`information_schema` | Hive 4 文档说明这两个系统 schema 是可选创建项；Hive 3.1.3 基线只过滤服务端实际返回项。见 [Apache Hive Quickstart](https://hive.apache.org/development/quickstart/) |

Gravitino 显式过滤时先调用单 Catalog load API 读取 `provider/type`，把 `hive`、`jdbc-mysql`、
`jdbc-postgresql`、`jdbc-doris`、`jdbc-clickhouse` 映射到同一引擎规则，再列 schema。当前还支持
`RELATIONAL` 的 `lakehouse-generic` 和 `lakehouse-iceberg`：两者不套用数据库系统库规则，直接
返回 Gravitino 当前身份可见的 namespace；本项目对 Generic Lakehouse 只验证 Lance table，表格式
由 table properties 的 `format=lance` 表达。默认包含路径不额外加载 Catalog。无法映射
provider/type 时返回 `MAPPING` 并 fail closed；不引入 catalog 缓存。provider 名称依据
[Gravitino 1.2.0 relational catalog 文档](https://gravitino.apache.org/docs/1.2.0/manage-relational-metadata-using-gravitino/)。

Lakehouse Catalog 没有本项目对应的 direct provider，本项目使用 `GRAVITINO_ONLY`；
`GRAVITINO_THEN_DIRECT` 仅适用于已有 direct-backed Gravitino provider，不为 Lakehouse Catalog
伪造 direct fallback。

## Hive 方言

真实 IT 覆盖普通查询、参数绑定、分页、`EXPLAIN`、兼容 HiveQL 更新入口和资源释放。
通用类型化建表与批量写入入口明确拒绝 Hive。

Hive 3.1.x 受 HIVE-23265 影响，公共分页查询只向服务端请求 `LIMIT (offset + rows)` 的
有界前缀，再由客户端丢弃前 `offset` 行；不探测运行时版本，也不改变其他引擎的 SQL
分页路径。
`tableExists` 通过列举并精确比较表名实现，避免依赖不同版本的 `SHOW TABLES LIKE` 模式
语义。

参考：[HIVE-11531](https://issues.apache.org/jira/browse/HIVE-11531)、
[Apache Hive SELECT](https://hive.apache.org/docs/latest/language/languagemanual-select/)。

## 元数据对象集合

Scala、Python 和 Go 的 Gravitino provider 都只调用 `/tables`，不会额外请求或合并 `/views`。
Gravitino 列类型三端均接受普通字符串，以及官方 `list`、`map`、`struct`、`union`、`unparsed`
和 `external` 类型对象。结构化类型递归转换为稳定的 Unified Query 字符串表示，例如
`list<string>`、`map<string,integer>`、`struct<label:string NULL,score:integer NOT NULL>` 和
`union<integer,string>`；External Type 保留 `catalogString`。未知对象结构、缺少必需的嵌套类型或
空类型按 `MAPPING` 失败，不把对象值静默转换为语言运行时字符串。
Go 的映射错误顶层消息保留具体 JSON 或字段解析原因，包括 column index 和 type kind；公共错误
仍为 `MAPPING` 且 fail closed，但不再用通用的 `invalid Gravitino table detail response` 隐藏 cause。
错误不得包含完整响应或与诊断无关的字段值。三端共同限制 Gravitino 成功响应为 10 MiB、复杂类型嵌套为
64 层；HTTP 200 中的非零 body `code` 会返回经脱敏的服务端 `type`、`message` 和 code。
独立 Gravitino JSON 客户端的旧 `fetchAllMetadata`/`FetchAllMetadata` 入口保留原有默认行为：
Scala/Python 为 lenient，Go 为 strict；三端新增或保留显式的 strict/lenient 入口用于可比调用，
但旧 JSON 与 Go map 返回模型不在本期强行合并。

Gravitino `LoadTable` 从 Table `partitioning` 中提取参与分区的源列，并复用现有
`ColumnMetadata` 填充 `partitionKeys` 和 `isPartitionKey`。例如 `day(event_time)` 只返回
现有 `event_time` 及其源列类型，不生成 `event_time_day` 或 transform 输出类型。identity、
year、month、day、hour、bucket、truncate、list、range 和 function 中可识别的字段引用按
普通列顺序去重；嵌套路径只标记顶层列。未知 strategy 不猜测字段，已知结构非法或引用不存在
顶层列时返回 `MAPPING`。

Gravitino table detail 的 table-level `properties` 映射到已有 `TableMetadata.properties`；安全的
`format`、`format-version`、`location` 等属性可以保留，凭据、access key、secret、token 和带
凭据 URI 必须过滤。Generic Lakehouse 的 Lance table 要求保留 `format=lance`；Catalog 名称不
用于推断 table format。Lance 不支持 partitioning，不伪造 partition keys 或 partition instances；
Iceberg 的 partition transform 只投影当前模型能够表达的源列，不编码为新的通用字段。

现有 `ListPartitions` 仅由 Gravitino provider 支持：identity 映射名称、字段值、可用 location
和 properties；range/list 只映射现有 `PartitionMetadata` 能自然表达的名称和 properties，不把
边界或多组值私自编码进 properties。结果先按名称排序再截取 `maximum/max_partitions`，该参数
必须大于零。Catalog 不支持分区实例时返回 `UNAVAILABLE`；`GRAVITINO_THEN_DIRECT` 对
`ListPartitions` 不回退直连。ClickHouse、Doris、MySQL、PostgreSQL 和 HiveServer2 直连均不
解析分区字段，`ListPartitions` 保持 `UNAVAILABLE`。

HiveServer2 direct 按服务端 metadata operation 返回其可识别的 table type，结果中可能包含 view。
因此主路径与 fallback 路径的对象集合和表类型字段可能不同；调用方不能假设两种来源返回
完全相同的对象集合。

ClickHouse 直连元数据优先使用 SHOW 语句。23.3 不支持 `SHOW FULL COLUMNS`，识别到该语法不支持时，
直连会查询 `system.columns` 获取当前身份可见的列、默认值和服务端计算的主键、排序键标记；如果查询
失败或没有可见列，返回错误，不把未知主键伪造为 false。23.3 和 24.8 不支持 `CHECK GRANT`，此时库级权限
字段返回未知。是否过滤系统库由每次 `ListSchemas` 调用决定。同一逻辑
Catalog 的部署验收要求 Gravitino 数据库集合是直连集合的
子集，双方共有数据库、表和列的公共字段一致。`dataType` 按 Gravitino 1.2.0 的
[ClickHouse 类型映射](https://gravitino.apache.org/docs/1.2.0/jdbc-clickhouse-catalog/#table-column-types)
比较语义，不要求规范类型字符串（如 `long unsigned`）与 ClickHouse 原生类型字符串
（如 `UInt64`）逐字相等；Nullable 列还需同时比较独立空值标记，并允许 ClickHouse 原生类型
保留外层 `Nullable(...)`。SDK 原样保留各来源的现有返回值，不在运行时归一化。直连可以
返回更多注释、键和库级权限信息。库级权限未知使用 `null`，不以 `false` 代替。

Doris 的 `engine=doris` 默认枚举当前身份可见 database；`engine=doris-instance` 仅为兼容别名。
两者对外均报告 canonical engine `doris`，并以
`SHOW DATABASES`、`SHOW FULL TABLES`、`SHOW FULL COLUMNS`、`SHOW CREATE` 和
`SHOW GRANTS` 枚举当前账号可见对象及整库读写权限。Doris 生产元数据路径不读取
`information_schema` 或 `mysql` 权限表。Gravitino 的 schema/table/column 集合必须是相同
身份直连结果的子集；普通标量类型比较公共字段，Gravitino 1.2.0 已知的 Doris 复杂类型误映射
不要求直连复制。

Doris 仅将 global、`internal` catalog 和 database 级 `SELECT_PRIV`/`LOAD_PRIV` 映射为
`canSelect/canInsert/canUpdate/canDelete`，table/column grant 不提升为整库权限；
`canCreateTable` 和 `canCreateDistributedTable` 始终为 `null`。标识符按 segment 安全引用并转义
反引号，但不会绕过 Doris 服务端自身的命名规则；internal database/table 的可创建名称仍由
锁定 Doris 版本及其 Unicode 配置决定。

MySQL 的 `engine=mysql` 默认枚举当前身份可见 database；`engine=mysql-instance` 仅为兼容别名。
两者使用服务端 `SHOW GRANTS`（含启用角色）计算库级读写和建表权限，对外报告 canonical engine
`mysql`，不读取权限系统内部表。

PostgreSQL 的 `engine=postgresql` 在配置 database 内枚举当前身份可见 schema；
`engine=postgresql-database` 仅为兼容别名，两者都
通过 `has_schema_privilege` 报告可确定的 schema `CREATE` 权限。该别名对外仍报告 canonical
engine `postgresql`，普通查询的 database/schema 语义不变。两种扩展模式都要求相同身份下
Gravitino 的 database/table/column 对象集合是直连结果的子集。

Hive 的同一逻辑 Catalog 还要求 Gravitino Hive Catalog 启用 `impersonation-enable`，并证明
Gravitino 与 HS2 使用同一有效主体和一致授权策略。逐层要求 Gravitino database、table、column
name 集合分别是 HS2 direct 的子集。Hive 原生类型与 Gravitino canonical type 按官方映射比较语义，
不要求字符串逐字相等。Hive 3.1.3 的 primitive `TYPE_NAME` 为大写，complex 类型保留完整文本；
decimal 由同一 `GetColumns` 行的 `TYPE_NAME`、`COLUMN_SIZE`、`DECIMAL_DIGITS` 组合为
`DECIMAL(precision,scale)`。SDK 不合并两侧集合，也不做
跨来源类型归一化。

## 错误与回退

`NETWORK`、`TIMEOUT`、`UNAVAILABLE`、`OVERLOADED` 是仅有的允许回退类别；DNS 失败归入
`NETWORK`。`AUTHENTICATION`、`PERMISSION`、`NOT_FOUND`、`INVALID_REQUEST`、
`INVALID_CONFIG`、`MAPPING` 和 `UNKNOWN` 均 fail closed。三端应优先遍历异常链并读取 HTTP 状态、
SQLState/vendor code、Thrift 状态和精确权限标记，只有没有安全证据时才保留 `UNKNOWN`。主动取消
不会触发回退；证书校验失败也 fail closed。错误消息应包含 operation/source 和脱敏的具体原因，
但不保证底层异常类或原始文本逐字一致。

远端 `TStatus.infoMessages` 中只有真实 Hive 3.1.3 IT 已证明稳定的精确标记可以改变错误类别。
精确 `HiveAccessControlException` 在 `GetColumns` 映射为 `PERMISSION`，登录拒绝使用精确认证
异常类或实测的 `Error validating the login` 标记。同一失败同时包含这些 fail-closed 标记与
基础设施标记时，适用 operation 的认证或权限标记优先，不能提升为允许回退的错误。Go 对未单独
取得真实证据的远端 `ConnectException`、`HiveMetaException` 等类名保持 `UNKNOWN`；本地 socket、
context、Thrift transport 的结构化错误仍按其实际类型映射。

仅解析 resolver 配置不会创建 provider 或打开连接；三端 factory 先验证 mode 与必填配置，再创建
Gravitino client 和 direct 连接。`GRAVITINO_THEN_DIRECT` 缺任一端都以 `INVALID_CONFIG` 失败，
不改写 mode。一个带 direct 的 resolver 只绑定一个逻辑 Catalog；Gravitino 成功但该 Catalog 不存在
时返回 `NOT_FOUND`，不触发 fallback。

HiveServer2 direct 的 source 为 `JDBC`，catalog properties 包含 canonical `engine=hive`、初始
`database` 和 `metadataTransport=hiveserver2`。其他 direct SQL provider 使用
`metadataTransport=sql`；Hive direct 不存在其他 provider 分支。
元数据 Resolver 的 HiveServer2 配置只包含用户名密码认证、传输模式、HTTP path 和超时；CA 文件、
证书校验和 truststore 不属于三端公共元数据配置。普通 Hive 查询连接器的独立 TLS 配置不受此约束。

三端 resolver 对 direct/gravitino 的已声明配置字段统一执行 fail-closed 校验；Gravitino endpoint
同时支持 URI 和 host/port 两种入口，URI 优先且不从 URI 推断数据库直连凭据。Go 保留既有 URI
兼容入口；Scala/Python 也提供 URI 装配入口。Gravitino 默认请求超时为 10 秒，可通过统一的
`httpTimeoutSeconds` 配置；Go 还保留 `HTTPTimeout time.Duration` 代码入口。Hive direct 的
timeout 公共配置统一使用秒整数，metadata direct 的 MySQL 连接默认采用 preferred TLS 协商。
Resolver 配置拒绝 URI userinfo、query 和 fragment；Go 独立 legacy `NewGravitinoClient` 入口保留
历史 URI userinfo 兼容行为。

## 未声明支持

- MySQL/PostgreSQL 客户端证书与双向 TLS；
- HiveServer2 Kerberos、Knox、ZooKeeper 服务发现和双向 TLS；
- CUSTOM/PAM 服务端插件的真实环境兼容声明；它们在协议层复用 PLAIN，但需要部署方自行验证；
- 云厂商或商业发行版扩展；
- 未经真实 IT 的 Hive 小版本或发行版扩展；
- Hive 超大结果集专项性能和内存保证。

未验证能力不用 mock 替代真实兼容声明。当前真实密码认证基线使用 binary + LDAP；普通查询连接器
若部署启用 TLS，可独立配置其信任材料。

## 验证入口与证据边界

标准验证入口如下；命令本身不表示任意代码基线已经通过，发布时必须记录提交 SHA、结果和日志：

```bash
# JVM 单元、通用 IT、Hive IT
mvn test
mvn test -Pintegration
mvn -Phive,hive-integration test

# Python 单元和可复现 IT
cd python
uv run --extra dev pytest -q tests/unit
UQ_NATIVE_IT_REQUIRED=1 UQ_RELATIONAL_IT_REQUIRED=1 \
  uv run --extra dev --extra postgres --extra hive --extra integration \
  pytest -q -m integration tests/integration \
  --ignore=tests/integration/test_quick_query_integration.py

# Go 单元、Gravitino IT、SQL/HiveServer2 provider IT
cd ../go
go test ./...
go test -tags=integration ./...
cd sqlmetadata/integration
go test -tags=integration ./...
```

Lakehouse Gravitino IT 使用已部署的真实 Catalog，不在测试中猜测或创建 provider-specific backend。
运行前注入以下环境变量：`GRAVITINO_URI`、`GRAVITINO_METALAKE`，以及两个 Catalog 各自的
`GRAVITINO_LAKEHOUSE_GENERIC_CATALOG/SCHEMA/TABLE` 和
`GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG/SCHEMA/TABLE`，认证环境按需注入
`GRAVITINO_USERNAME` 和 `GRAVITINO_PASSWORD`。Go 使用 `go test -tags=integration ./...`；
Python 使用 `uv run --extra dev --extra integration pytest -q -m external_integration
tests/integration/test_lakehouse_metadata.py`；JVM 测试由 `mvn test -Pintegration` 的
`AllIT` 聚合入口执行。未配置两个 Catalog 时，三端 Lakehouse IT 明确跳过，不把跳过当作通过。

仓库锁定 `apache/gravitino:1.2.0`。分区元数据 IT 使用镜像内置 Iceberg REST 服务验证 Table
`partitioning` 和 partition detail；其他 Gravitino 主路径 IT 使用镜像内置的 `jdbc-doris`、Hive 或
`jdbc-mysql` catalog；标准发行包和镜像还包含 `jdbc-postgresql`，但当前套件未用它验证
Gravitino 主路径。标准镜像不包含可选 ClickHouse catalog，SQL metadata IT 因此从 Maven
Central 安装同版本 `gravitino-catalog-jdbc-clickhouse` 和 ClickHouse JDBC 0.7.1，连接同一个
默认 ClickHouse 容器验证 Gravitino 是直连结果的子集；此前的验证基线为 25.3.2.39。发行包的 catalog 清单见
[Gravitino 1.2.0 安装说明](https://gravitino.apache.org/docs/1.2.0/how-to-install/)。

真实套件覆盖 JVM/Python Hive 的兼容端点与 LDAP + TLS 密码认证、三端对真实 HiveServer2 3.1.3
的结构化元数据读取、五类引擎的直连路径，以及真实 Gravitino Hive Catalog 的同身份
子集、认证/权限 fail-closed、网络回退和双侧错误上下文。
历史运行结果只能证明其记录的代码和环境，不能自动作为后续发布证据。

升级数据库、Hive、Gravitino、JDBC/Python 驱动或语言运行时时，更新本矩阵并运行对应真实
IT。升级 HiveServer2 或客户端协议依赖时必须重新运行三端真实 metadata IT 和 Gravitino Hive
对照，不能从已有版本静默外推。
