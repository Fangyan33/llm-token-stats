# 独立 Envoy 公共资源

每个命名空间安装一次。先部署 Redis、Doris 并初始化表，参考[独立部署手册](../../docs/standalone-deployment.md)。本 Chart 管理客户端连接信息及 Discovery 权限。Redis 服务端使用的密码须与下方提供的密码一致。

在仓库根目录执行。凭据文件只包含值，不带末尾换行。无密码 Redis 可省略 redis.password。DSN 是包含库名的完整 MySQL DSN，库名必须与 doris.database 相同，SQL 和 Stream Load 共用其中的凭据。默认 Stream Load 地址是单机版 BE，外部部署可指定 FE HTTP 地址。

```sh
helm upgrade --install common helm/standalone-common -n ai --create-namespace \
  --set redis.host=rate-limiter-redis --set redis.port=6379 \
  --set doris.fe_url=http://llm-token-stats-doris:8040 --set doris.database=metering \
  --set-file redis.password=/path/to/redis-password \
  --set-file doris.dsn=/path/to/doris-dsn
```

- 固定使用 ServiceAccount、Role、RoleBinding `llm-token-stats-discovery`，允许 list/watch 本命名空间所有 Pod 和 ConfigMap。仅 Discovery 挂载令牌，按名称监听自己池的成员配置。
- ConfigMap `llm-token-stats-common` 保存 Redis 地址、Doris HTTP 地址和库名。Secret `llm-token-stats-common-credentials` 保存 Redis 密码和 Doris DSN。Helm release 记录也包含部署时传入的凭据。
- 安装后按[推理池手册](../standalone-envoy/README.md)创建各池。更新公共配置或凭据后逐池排空待投递记录并执行 `kubectl -n ai rollout restart statefulset/deepseek` 和 `kubectl -n ai rollout status statefulset/deepseek`。EPP 无需重启。
- 所有依赖此 Chart 的池卸载后，才可执行 `helm uninstall common -n ai`。
