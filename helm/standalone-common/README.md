# 独立 Envoy 公共资源

每个命名空间安装一次。先部署 Redis、Doris 并初始化表，参考[独立部署手册](../../docs/standalone-deployment.md)。本 Chart 管理客户端连接信息及 Discovery 权限。Redis 服务端使用的密码须与下方提供的密码一致。

在仓库根目录执行。凭据文件只包含值，不带末尾换行。无密码 Redis 可省略 `redis.password`。DSN 是包含库名的完整 MySQL DSN，库名必须与 doris.database 相同，SQL 和 Stream Load 共用其中的凭据。默认 Stream Load 地址是单机版 BE，外部部署可指定 FE HTTP 地址。

```sh
helm upgrade --install common helm/standalone-common -n ai --create-namespace \
  --set redis.host=rate-limiter-redis --set redis.port=6379 \
  --set doris.fe_url=http://llm-token-stats-doris:8040 --set doris.database=metering \
  --set-file redis.password=/path/to/redis-password \
  --set-file doris.dsn=/path/to/doris-dsn
```

- 固定使用 ServiceAccount、Role、RoleBinding `llm-token-stats-discovery`，允许 list/watch 本命名空间所有 Pod 和 ConfigMap。仅 Discovery 挂载令牌，按名称监听自己池的成员配置。
- ConfigMap `llm-token-stats-common` 保存 Redis 地址、Doris HTTP 地址和库名。Secret `llm-token-stats-common-credentials` 保存 Redis 用户名、密码和 Doris DSN。Helm release 记录也包含部署时传入的凭据。
- 安装后按[推理池手册](../standalone-envoy/README.md)创建各池。更新公共配置或凭据后逐池排空待投递记录并执行 `kubectl -n ai rollout restart statefulset/deepseek` 和 `kubectl -n ai rollout status statefulset/deepseek`。EPP 无需重启。
- 所有依赖此 Chart 的池卸载后，才可执行 `helm uninstall common -n ai`。

## Redis ACL 用户名

使用自定义 ACL 用户时，在上述命令中加入 `--set-string redis.username=llm-gateway`，并通过 `redis.password` 提供该用户的密码。省略用户名或设为 `""` 时使用 Redis 默认用户。Chart 只配置客户端，需提前在 Redis 创建账号并授权。

首次启用时，先升级公共 Chart，再逐池使用新版推理池 Chart 和包含此功能的 Counter Service、Observer 镜像。两个容器都从公共 Secret 读取 `REDIS_USERNAME` 和 `REDIS_PASSWORD`，兼容缺少用户名键的旧 Secret。

Kafka 模式下，发行包中的 Consumer 单独部署。启用 Token 配额补扣时，使用新版 Consumer 镜像，并在其 Deployment 中将 `TOKEN_QUOTA_REDIS_ADDR` 指向同一 Redis，将 `REDIS_USERNAME` 和 `REDIS_PASSWORD` 通过 `secretKeyRef` 引用公共 Secret 的同名键。

## 共享 Kafka 地址和 Topic

将以下内容合并到公共 Chart 的 values 文件中，保留原来的 Redis 和 Doris 配置。

```yaml
kafka:
  bootstrap_servers:
    - kafka-0.kafka.svc.cluster.local:9092
    - kafka-1.kafka.svc.cluster.local:9092
  topic: llm-metering-events
```

公共 ConfigMap 将地址列表用英文逗号连接为 `KAFKA_BOOTSTRAP_SERVERS`，将 Topic 写入 `KAFKA_TOPIC`。使用 Helm 部署 Kafka 推理池时须同时提供这两个字段。空值会让 Chart 省略对应键，导致推理池 Observer 启动校验失败。Consumer 仍可从自身 JSON 读取缺失的字段。直接设置环境变量时，Observer 和 Consumer 会在校验前覆盖对应字段，并去除每个地址两端的空白。Kafka 模式下，显式设置空字符串、空地址项或非法 Topic 会导致配置校验失败。

公共配置影响同一命名空间内所有引用它的 Kafka 推理池和 Consumer。先准备好目标 Topic 和 Consumer，再为需要使用 Kafka 的池设置 `observer.config.output_mode: kafka`。使用外部 Kafka 时，发行包自带的初始化 Job 无法为外部集群创建 Topic。

首次升级需使用包含此功能的 Observer、Consumer 镜像、推理池 Chart 和发行包中的 `options/kafka/40-applications.yaml`。旧版 Consumer 部署需更新清单才能引用公共配置。后续仅修改公共 ConfigMap 时，环境变量在 Pod 重建后生效。切换集群或 Topic 前先暂停相关流量，确认各池待发记录和旧 Topic 消费积压均已清空。更新公共配置后，先重启 Consumer，再逐池重启并恢复流量。

```sh
kubectl -n ai rollout restart deployment/llm-token-stats-consumer
kubectl -n ai rollout status deployment/llm-token-stats-consumer
kubectl -n ai rollout restart statefulset/deepseek
kubectl -n ai rollout status statefulset/deepseek
```
