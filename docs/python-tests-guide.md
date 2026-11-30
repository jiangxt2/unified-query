# Python 测试指南

## 测试层级

| 层级 | 目录 | 外部依赖 | 用途 |
| --- | --- | --- | --- |
| 单元测试 | `python/tests/unit` | 无 | 配置、协议、pool、SQL 安全、metadata、事件 |
| 可复现集成测试 | `python/tests/integration` | Docker/真实容器 | 五引擎、Gravitino、HiveServer2 metadata、回退与写入 |
| 旧外部环境入口 | `test_quick_query_integration.py`、`tests/gravitino` | 调用方预置服务 | 使用 `external_integration`，不属于标准可复现矩阵 |

所有真实基础设施版本读取仓库根目录 `it-versions.json`。标准发布命令显式将 native 和关系型
基础设施标记为 required；容器启动失败、版本不匹配或 Docker 不可用均应失败，不通过 skip
制造绿色结果。未设置 required 标志的本地诊断允许相关 fixture skip，不能作为发布证据。

## 安装测试依赖

```bash
cd python
uv sync --extra dev --extra postgres --extra hive --extra integration
```

`dev` 已包含 pytest、Docker 和 Testcontainers；显式列出 `integration` 用于表达运行真实 IT 的
意图。PostgreSQL/Hive 测试还需要对应 runtime extra。

## 单元测试

```bash
cd python
uv run --extra dev pytest -q tests/unit
```

主要覆盖：

- ClickHouse HTTP/native/MySQL protocol pool；
- MySQL、PostgreSQL 和 Hive connector；
- connection pool key、并发初始化和泄漏检测；
- quick connection string 与错误路径；
- SQL identifier 和参数安全；
- Gravitino/JDBC/HiveServer2 provider、resolver 和 factory assembly；
- 查询事件与异常类型；
- 并行批量写入的内部语义。

Impyla 固定版本契约测试证明底层结构化 operation 保留 column comment、nullable 和 ordinal；
真实 Hive 服务端兼容性仍只由 Hive 3.1.3 IT 证明。

## 标准集成测试矩阵

标准命令：

```bash
cd python
UQ_NATIVE_IT_REQUIRED=1 UQ_RELATIONAL_IT_REQUIRED=1 \
  uv run --extra dev --extra postgres --extra hive --extra integration \
  pytest -q -m integration tests/integration \
  --ignore=tests/integration/test_quick_query_integration.py
```

两个 required 标志确保 ClickHouse native、MySQL 和 PostgreSQL 基础设施不可用时测试失败，
而不是跳过。该命令是长耗时测试。发布测试计划中同一代码、测试、配置和环境状态只运行一次
完整套件，并保存完整日志。

| 测试文件 | 真实覆盖 |
| --- | --- |
| `test_clickhouse_workflow.py` | ClickHouse HTTP 查询、DDL、写入 |
| `test_clickhouse_native_workflow.py` | ClickHouse native 查询、流式和 pool |
| `test_doris_workflow.py` | Doris 查询、分页、DDL、写入 |
| `test_relational_workflow.py` | MySQL、PostgreSQL 查询和写入 |
| `test_hive_workflow.py` | HiveServer2 查询、分页、metadata、SQL-standard authorization、认证/TLS、HiveQL |
| `test_connection_pool.py` | 真实连接生命周期 |
| `test_roaring_bitmap.py` | 实际位图写入 |
| `test_metadata_routing.py` | Gravitino 主路径、五类直连（Hive 走 HS2）、回退 |
| `test_it_versions.py` | 清单和运行时版本断言 |

fixture 自行管理 ClickHouse、Doris、MySQL、PostgreSQL、Hive、OpenLDAP 和 Gravitino 容器。
当前版本以 `it-versions.json` 为准，不在本文复制浮动标签。

## 定向诊断

开发过程中只有在定位失败或验证刚修改的局部行为时运行定向集成测试。例如：

```bash
uv run --extra dev --extra postgres pytest -q \
  tests/integration/test_relational_workflow.py -m integration

uv run --extra dev --extra hive pytest -q \
  tests/integration/test_hive_workflow.py -m integration

uv run --extra dev --extra postgres --extra hive pytest -q \
  tests/integration/test_metadata_routing.py -m integration
```

如果之后还要运行完整矩阵，定向用例只用于诊断，最终完整套件最多再运行一次。已通过且代码、
测试、基础设施和运行配置都未变化时不得重复获取同一证据。

## 外部 quick-query 入口

`test_quick_query_integration.py` 和 `tests/gravitino` 依赖调用方预置服务和环境变量，不由标准 fixture
管理，因此使用 `external_integration` 标记，不属于标准命令。只有需要验证指定外部环境时才单独运行，并记录目标版本、配置
来源和结果：

```bash
uv run --extra dev pytest -q \
  tests/integration/test_quick_query_integration.py -m external_integration
```

`tests/gravitino` 使用 `GRAVITINO_URI`（或 `GRAVITINO_HOST` 和 `GRAVITINO_PORT`）、`GRAVITINO_METALAKE`、`GRAVITINO_TEST_CATALOG`、`GRAVITINO_TEST_SCHEMA` 和 `GRAVITINO_TEST_TABLE` 指定调用方预置的服务及对象；认证按需通过 `GRAVITINO_USERNAME` 和 `GRAVITINO_PASSWORD` 配置。

不得在命令或日志中打印包含密码的连接字符串。

## 统一运行器

仓库保留 `python/tests/run_all_tests.py` 兼容入口：

```bash
cd python/tests
uv run python run_all_tests.py --unit
uv run python run_all_tests.py --integration
```

它按 pytest marker 过滤，但不会自动安装 PostgreSQL/Hive extras，也不会自动排除旧 quick-query
入口。发布验收优先使用本文显式 pytest 命令，避免范围含糊。

## 静态检查

```bash
cd python
uv run --extra dev ruff check .
```

静态检查不替代单元或集成测试。只修改 Markdown 文档时执行 `git diff --check` 和事实核对，不因
文档变更重新运行容器 IT。

## 测试台账

长耗时运行前记录：

| 字段 | 内容 |
| --- | --- |
| 套件 | 完整命令或具体文件 |
| 覆盖 | 引擎、协议、认证和 provider |
| 代码状态 | 提交 SHA、工作区是否干净 |
| 环境 | Docker/runtime 与 `it-versions.json` |
| 运行理由 | 最终验收或失败诊断 |
| 结果 | 通过/失败/中断、日志路径、失败根因 |

失败后先修复根因；只有生产代码、测试、基础设施、配置发生变化，或上次结果失败/中断/不可信时
才重跑对应长耗时套件。

## 常见问题

### ImportError

确认在 `python/` 中使用当前 UV 环境，并已安装相关 extra：

```bash
uv sync --extra dev --extra postgres --extra hive
```

### Docker 或容器启动失败

检查 Docker daemon、磁盘、端口和测试日志。不要将基础设施失败改成 skip，也不要无依据清理全部
Docker 数据或依赖缓存。

### 版本断言失败

检查实际服务镜像和 `it-versions.json`。升级版本必须先修改兼容性方案和测试预期，不能放宽断言
绕过不一致。

### Hive 认证失败

核对 PLAIN/NOSASL、binary/http、TLS CA 和服务端认证配置。认证失败不得自动尝试 NOSASL。

## 相关文档

- [Python README](../python/README.md)
- [Python API](api/python-api.md)
- [兼容矩阵](compatibility-matrix.md)
