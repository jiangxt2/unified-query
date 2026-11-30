# HiveServer2 metadata provider

`hiveserver2metadata` 通过 HiveServer2 TCLI 的 `GetSchemas`、`GetTables`、`GetColumns` 提供固定的
只读元数据接口，不执行调用方 SQL，也不连接 metastore database。

## 统一 Factory

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "warehouse", Engine: unifiedquery.EngineHive,
		Host: "hive.example.internal", Port: 10000,
		Database: "default",
		Username: os.Getenv("HIVE_USERNAME"),
		Password: os.Getenv("HIVE_PASSWORD"),
	},
})
```

有用户名时 factory 使用 PLAIN，无用户名时使用 NOSASL。`PLAIN` 是否由 LDAP、PAM、CUSTOM 或
NONE 验证由 HiveServer2 决定；客户端不会在认证失败后降级为 NOSASL。调用方应通过 `context`
设置 deadline 或主动取消。

元数据 Resolver 只支持 HiveServer2 的用户名密码认证、传输模式、HTTP path 和超时配置；CA 文件、
证书校验和 truststore 不属于该公共配置。`PLAIN` 是否由 LDAP、PAM、CUSTOM 或 NONE 验证由
HiveServer2 决定。

## 元数据语义

- `Source()` 返回 `JDBC`，catalog properties 包含 `engine=hive`、初始 `database` 和
  `metadataTransport=hiveserver2`；
- table type、comment、column type、comment 和 ordinal 使用服务端结构化结果；
- `defaultValue` 固定为 `nil`；SQL NULL 或 `columnNullableUnknown` 以
  `nullable=true` 和 `properties.hiveNullable=unknown` 传递；
- `ListPartitions` 返回 `UNAVAILABLE`；
- `ListDatabasePrivileges` 的六个权限指针均为 `nil`；
- `ListSchemas` 默认包含来源可见的 `sys`、`information_schema`，传 `false` 时过滤；
- `GetColumns` 失败仅在异常链或 info message 带精确远端 `HiveAccessControlException` 类标记时
  归为 `PERMISSION`；SQLState `42000` 单独不足以证明授权失败，其他未知错误保持 fail closed。

低层 `hiveserver2metadata.New` 只作为 SDK 内部装配和测试接缝；业务代码使用统一 factory。
