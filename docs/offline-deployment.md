# AI 网关离线包部署

## 重要修复｜2026-12-12 Observer 断流后网关段错误和请求超时

旧版采集 Wasm 在 Observer 异常退出后可能导致网关请求超时，后续配置更新还可能触发 Envoy 段错误。修复版在 Kubernetes 1.22.17、Istio 1.13.5 原版控制面和数据面上完成单插件故障注入，192 个 SSE 请求全部通过，网关零重启。双插件场景仍需单独验收。

**升级前先确认旧网关是否经历过断流。** 如果发生过断流或无法确认，热更新可能触发旧上下文清理。建议按以下顺序操作。

1. 在独立网关验证新版 Wasm。
2. 将流量切出旧实例，等待现有请求结束后再替换实例。
3. 发布时同步更新 Observer 提供的 Wasm 和 EnvoyFilter 中的摘要。

详见[故障复现、修复原理与上线注意事项](verification/observer-stream-disconnect.md)。

以下命令在分发包根目录执行。包内默认使用 Doris 直写，开发清单采用单节点和开发凭据。生产使用满足实际容量、持久化和认证要求的基础设施。目标集群需已有 Istio、业务路由和鉴权，节点需能拉取或已导入 `manifest.json` 的 `external_images`。

## 部署采集服务

先从 `manifest.json` 读取 `namespace`、`gateway_namespace`、`gateway_filter_name` 和 `gateway_selector`。示例是默认值，执行前替换上下文、部署名和必要变量。

```sh
CONTEXT=目标集群上下文
METERING_NAMESPACE=metering
GATEWAY_NAMESPACE=istio-system
GATEWAY_FILTER=llm-token-stats-envoyfilter-wasm
GATEWAY_DEPLOYMENT=目标网关部署名

sha256sum -c SHA256SUMS
# 在所有可能调度相关 Pod 的节点上按实际容器运行时导入。
docker load -i images/images.tar
# sudo ctr -n k8s.io images import images/images.tar

kubectl --context "$CONTEXT" apply -f 00_nstruction/00-namespace.yaml -f 00_nstruction/10-doris.yaml \
  -f 00_nstruction/20-doris-migrations.yaml -f 00_nstruction/30-doris-init.yaml
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" wait --for=condition=complete \
  job/llm-token-stats-doris-init --timeout=20m
kubectl --context "$CONTEXT" apply -f 01_application/20-config.yaml \
  -f 01_application/40-applications.yaml -f 01_application/50-usage-worker.yaml
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" rollout status \
  statefulset/llm-token-stats-observer --timeout=5m
```

## 启用并验证采集

包内 EnvoyFilter 通过工作负载标签匹配，省略代理版本和代理命名空间条件。发布在 Istio 根配置命名空间时，其他命名空间的同标签网关也可能匹配。应用前核对所有匹配网关的兼容性和实际范围。重推命令只检查 EnvoyFilter 所在命名空间内的 Pod，其他匹配网关须各自验证。确认网格允许网关经 9093 下载 Wasm、经 9090 建立 HTTP/2 采集流。

在目标网关 Pod 模板的 `proxy.istio.io/config` 注解里，将 `.*extension_config_discovery.*` 合并到现有 `proxyStatsMatcher.inclusionRegexps`。关闭 Agent 远程下载转换前核对同一网关上的其他远程 Wasm，再设置环境变量并等待滚动完成。

```sh
kubectl --context "$CONTEXT" -n "$GATEWAY_NAMESPACE" set env \
  deployment/"$GATEWAY_DEPLOYMENT" ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false
kubectl --context "$CONTEXT" -n "$GATEWAY_NAMESPACE" rollout status deployment/"$GATEWAY_DEPLOYMENT"
kubectl --context "$CONTEXT" apply -f 03_envoyfilter/envoyfilter.yaml
python3 "$SOURCE_DIR/scripts/reload_gateway_filter.py" --context "$CONTEXT" \
  --gateway-namespace "$GATEWAY_NAMESPACE" --envoyfilter-name "$GATEWAY_FILTER"
```

重推工具不随分发包提供；需要重推时，准备与分发包版本一致的源码，将 `SOURCE_DIR` 设置为源码目录。上面的 Python 命令从该目录调用脚本，默认操作采集插件。首次启用、下载恢复、网关重启或扩容后均显式重推。重推完成后，经实际灰度路由发送已授权的 JSON 和 SSE 请求，核对业务响应、Observer 指标和 Doris 对应的开始及结果事件。Kafka 模式同时检查 Consumer 的可见回执和消费位点。业务 HTTP 200 和 ECDS 安装计数只覆盖各自环节。这里的验证需在目标环境执行。

## 停用与回退

停用采集时执行 `kubectl --context "$CONTEXT" delete -f 03_envoyfilter/envoyfilter.yaml`，等待网关同步，并验证鉴权及业务路由。版本回退按目标版本恢复 Observer 镜像，再恢复匹配的 EnvoyFilter 并验证激活。保留 Observer PVC 以恢复已刷盘的积压。

## 按需部署并发限流和 Token 配额限流

限流依次部署 Redis、Counter Service 和独立 EnvoyFilter。已有采集可以先按上节部署。需要并发限流或 Token 配额限流时应用以下清单。包内限流 Wasm 和 Counter Service 同时包含两种实现，插件配置直接内嵌在 EnvoyFilter 中，不再分发 `rate-limiter-plugin-config.yaml`。

1. 检查 `manifest.json` 中的 `rate_limiter_namespace`、`gateway_namespace` 和 `gateway_selector`。网关侧请求顺序为鉴权、采集、限流、router。核对匹配工作负载和活动监听器中的顺序。
2. 使用新 Redis 时，在限流服务命名空间创建 `rate-limiter-redis-secret`，用键 `redis-password` 提供实际密码。已有部署复用同一 Secret 和 PVC。按顺序应用 `00_nstruction/11-redis.yaml` 和 `01_application/41-counter-service.yaml`。
3. 等待 Counter Service 就绪。从管理网络通过 `/conn-quota` 或包内 `scripts/import-service-configs.sh` 写入 Service 端口规则。共享规则先于具体 Key 的独立规则写入。确认 `/wasm/rate-limiter-plugin.wasm` 的 SHA-256 与 `manifest.json` 相符，再应用 `03_envoyfilter/rate-limiter-plugin-envoyfilter.yaml`。
4. 关闭了 Agent Wasm 下载转换的网关，可使用同版本源码中的 `scripts/reload_gateway_filter.py` 重推限流 ECDS（`SOURCE_DIR` 为源码目录，工具不随分发包提供）。运行 `python3 "$SOURCE_DIR/scripts/reload_gateway_filter.py" --context <目标上下文> --gateway-namespace <网关命名空间> --rate-limiter`。旧源码部署需增加 `--envoyfilter-name rate-limiter`。网关需启用 `.*extension_config_discovery.*` 指标。使用真实路由验证放行及超限 429。单独停用限流可删除限流 EnvoyFilter。回滚限流时同时恢复对应版本的 Counter Service 镜像和 EnvoyFilter，保持 Redis 原卷及配置。Observer 有独立的升级和回滚入口。

Token 配额限流还需要完成以下配置：

- 包内 EnvoyFilter 已启用 `token_quota`；使用 `/token-quota` 管理配额规则，JSON 身份字段为 service、api_key_hash，显式提供 enabled、periods，不传 port。没有匹配规则的请求直接放行。
- Observer 清单已包含 `TOKEN_QUOTA_REDIS_ADDR`，自动指向打包参数指定的限流命名空间。`REDIS_PASSWORD` 引用本命名空间 Secret 的 `redis-password` 键。默认 Service 和 Secret 为 `rate-limiter-redis`、`rate-limiter-redis-secret`，旧源码名称模式使用 `redis-service`、`redis-secret`。密码引用设为可选，以便尚未部署限流 Redis 时采集服务仍可启动。启用配额前须创建密码 Secret，跨命名空间时在采集命名空间创建同名、同密码 Secret，创建或更新后重启 Observer。Kafka 模式升级时先更新 Consumer，再更新 Observer。新 Consumer 无需 Redis 配置，历史积压事件只用于统计。`REDIS_KEY_PREFIX` 必须与 Counter Service 一致，默认 `rl:`。
- 空 Redis 可直接写入配额规则，无需初始化账本。本次 API 升级不迁移旧规则和累计值，使用新 `conn:v2:`、`tq:v2:{tq}:` 键空间，须重新配置。新布局正常运行后保留其账本；重置用量使用 `POST /token-quota/reset`，不清去重记录。依赖故障时按故障放行。
- 验证真实用量扣减和超限响应：并发超限默认返回 `Concurrent request limit exceeded`，Token 配额耗尽返回 `Token quota exceeded`，状态码均为 429。

升级时将限流 EnvoyFilter 中的 `domains` 迁移到 `accepted_request_hosts`。省略或空名单会跳过限流，所有合法 DNS 域名参与限流需写入 `["*"]`。采集使用自己的名单。

已有旧发行包的集群沿用 `rate-limiter-plugin`、`rate-limiter-counter-service`、`rate-limiter-redis` 及其 Secret、PVC。包的限流命名空间须与旧服务相同，对应打包参数为 `--rate-limiter-namespace`。若旧集群直接应用过源码模板，使用通过 `--rate-limiter-legacy-source-names` 生成的分发包，以沿用 `rate-limiter`、`counter-service`、`redis-deployment`、`redis-service`、`redis-secret` 和 `redis-pvc`。部署前先核对现网名称、selector、Secret 和 PVC。旧 `token-stats` 若还挂载在网关上，先移除其过滤器并确认活动监听器已更新，再升级 Wasm 下载服务。旧限流 Wasm 使用旧构建方式时只在原代理版本上验证过。跨代理版本升级时先更新 Counter Service 和限流 EnvoyFilter，在原代理上验证 429，再升级代理并启用采集。回到旧发行包前要核对旧 Wasm 与目标代理的兼容性。

在本地 `istio/proxyv2:1.14.6` 双插件联测中，Observer 停机后复现了 Envoy 在 gRPC 流清理期间崩溃、网关容器重启。双插件上线需要在目标数据面上通过 Observer 停机、业务继续转发、采集恢复及网关零重启验收。

## 按需部署 Kafka

通过包内 `options/kafka/` 启用 Kafka。先部署 broker、topic 和 Consumer，最后应用 Observer 的切换配置并重启。若已按环境修改 Observer 参数，将相同修改同步到可选 ConfigMap 后再应用。

```sh
kubectl --context "$CONTEXT" apply -f options/kafka/10-infrastructure.yaml \
  -f options/kafka/20-config.yaml -f options/kafka/30-init.yaml
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" wait --for=condition=complete job/llm-token-stats-kafka-init --timeout=20m
kubectl --context "$CONTEXT" apply -f options/kafka/40-applications.yaml
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" rollout status deployment/llm-token-stats-consumer --timeout=5m
kubectl --context "$CONTEXT" apply -f options/kafka/50-observer.yaml
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" rollout restart statefulset/llm-token-stats-observer
kubectl --context "$CONTEXT" -n "$METERING_NAMESPACE" rollout status statefulset/llm-token-stats-observer --timeout=5m
```

切换配置会保留 Doris 连接，原卷上的 Doris 积压可以继续补发。切回直写时，先在当前 Observer 配置中将 `observer.output_mode` 改为 `doris` 并重启，同时保留 Kafka 连接。待各 Observer 的 Kafka 积压归零且 Consumer 消费完毕后，再恢复默认 ConfigMap 并下线 Kafka 相关组件。

### API key 请求头默认值

`make package DEPLOY_MODE=istio` 为采集和限流两个插件生成相同的候选顺序：

```yaml
api_key_header:
  - x-sfe-api-key
  - Authorization
```

优先直接读取 `x-sfe-api-key`；缺失或非法时尝试 `Authorization`，去掉 Bearer 前缀后取值。采集配置位于 `03_envoyfilter/config/gateway-observer.json` 和 `03_envoyfilter/envoyfilter.yaml`，限流配置位于 `03_envoyfilter/rate-limiter-plugin-envoyfilter.yaml`。调整时须保持两个插件的候选顺序一致。

## 配额管理脚本

包内 `scripts/counter-service-client/README.md` 说明两组测试脚本的使用方法。运行前检查 `BASE_URL`、Service、端口和测试身份。示例会覆盖对应规则，仅在测试环境执行。批量导入工具位于 `scripts/import-service-configs.sh`。

Wasm 随镜像交付，摘要见 `manifest.json`。独立 SQL 位于 `00_nstruction/migrations/`，初始化 Job 使用 `20-doris-migrations.yaml` 里的单副本 SQL。
