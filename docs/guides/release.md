# 发布指南

公开仓库的发布流程尚未确定。发布 Maven、Python 或 Go 制品前，应确认目标仓库、坐标、版本、许可证和发布权限，并从待发布的源码验证制品与消费方式。

## Python 发布准备

Python 包名为 `unified-query-api`，版本来自 `python/pyproject.toml`。发布前确认 PyPI 包名权限、版本可用性和候选提交的 CI 结果；检查 wheel、sdist 的内容，并验证独立环境安装和导入。

首次发布前，在 PyPI 配置 pending Trusted Publisher：仓库 owner 为 `jiangxt2`、仓库为 `unified-query`、workflow 文件为 `python-publish.yml`、环境为 `pypi`。如果项目已经存在，使用现有项目的 Trusted Publisher 设置。配置 pending publisher 不会预留包名。

将发布配置合入默认分支后，针对经确认的提交创建并推送与包版本一致的标签（例如 `v2.1.0`），在 Actions 手动运行 `Python PyPI Publish` 并选择该标签。workflow 校验标签与包版本、构建并检查两个制品，然后使用 Trusted Publishing 上传 PyPI。配置账户、创建和推送标签、执行发布均须分别获得授权。发布后从 PyPI 安装对应版本并验证导入。

Go SDK 位于 `go/` 子目录，模块路径为 `github.com/jiangxt2/unified-query/go/v2`。Go 版本标签需要与模块子目录和主版本一致；创建标签与发布制品前应单独确认版本和验证结果。
