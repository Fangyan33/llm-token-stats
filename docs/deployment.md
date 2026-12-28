# AI 网关构建、发布与源码部署

## 重要修复｜2026-12-12 Observer 断流后网关段错误和请求超时

旧版采集 Wasm 在 Observer 异常退出后可能导致网关请求超时，后续配置更新还可能触发 Envoy 段错误。修复版在 Kubernetes 1.22.17、Istio 1.13.5 原版控制面和数据面上完成单插件故障注入，192 个 SSE 请求全部通过，网关零重启。双插件场景仍需单独验收。

**升级前先确认旧网关是否经历过断流。** 如果发生过断流或无法确认，热更新可能触发旧上下文清理。建议按以下顺序操作。

1. 在独立网关验证新版 Wasm。
2. 将流量切出旧实例，等待现有请求结束后再替换实例。
3. 发布时同步更新 Observer 提供的 Wasm 和 EnvoyFilter 中的摘要。

详见[故障复现、修复原理与上线注意事项](verification/observer-stream-disconnect.md)。

默认使用 `make package` 生成[独立 Envoy 推理池](standalone-deployment.md)制品。后文介绍显式指定的 `DEPLOY_MODE=istio`。

Istio 发行包提供用量采集和可选的并发限流。目标网关、业务路由和鉴权由 Istio 环境提供。部署步骤见[离线包部署手册](offline-deployment.md)。

## 编译与构建镜像

### 工具与版本

主模块使用 Go 1.25.0，插件使用 TinyGo 0.40.1 和仓库内固定的 Proxy-Wasm SDK，Python 脚本需要 3.10+。`make test` 包含 Go 竞态测试，需要可用的 C 编译器；开发联调还需要 Docker Engine 和 Docker Compose v2。以下命令均在仓库根目录执行。

Compose 直接加载联调使用 proxyv2 1.13.5；ECDS 隔离评估的数据面和控制面均固定为 1.13.5。Kafka 和 Doris 分别使用 3.9.2、4.1.3。替换网关或 SDK 版本后，需要重新验证 ABI、hostcall 和过滤器行为。

```sh
make test       # 契约检查、Python 测试、主模块和独立插件模块的 Go 竞态测试
make build      # 生成 dist/observer、dist/consumer、dist/usage-worker、dist/fixture
make wasm       # 生成 dist/gateway-observer-v1.wasm，并检查 ABI
make manifest   # 生成 dist/collection-manifest.json，记录工具版本与文件摘要
```

修改 Protobuf 后使用 `make generate` 重新生成代码；protoc 及插件的固定版本见[组件运行说明](collection-components.md#协议生成与版本)。

### Observer 与 Consumer 镜像

项目构建的镜像及项目创建的 Kubernetes 对象使用 `llm-token-stats-` 前缀。命名空间、官方依赖镜像及合仓迁入的旧限流对象沿用其名称。现有源代码路径、二进制和 Wasm 文件名保持不变。

升级时，改名后的清单会创建新资源。先停用旧 Consumer、usage-worker 和旧采集 EnvoyFilter，再启用对应新工作负载，避免重复调度或重复过滤；Kafka/Doris 数据及 PVC 迁移需单独安排，不会自动搬迁或删除。旧 EnvoyFilter 包括固定名、按 UID 或标签摘要生成的旧名称，应按旧清单移除。

两个 Dockerfile 都从源码构建 Go 服务二进制。Observer 镜像还会复制宿主机上 `make wasm` 生成的插件，因此必须先生成 Wasm，再构建镜像。

镜像版本由 `scripts/image_tag.py` 统一生成：当前提交有 Git tag 时使用该 tag，否则使用至少 12 位 commit 短 hash，例如 `llm-token-stats-observer:v1.2.3` 或 `llm-token-stats-observer:2d36b71036b8`。同一提交有多个 tag 时，按 Git 版本排序取最高项；历史提交的 tag 不用于当前版本。Git tag 不符合 Docker tag 的字符或长度限制时，脚本直接报错。

以下以 `linux/amd64` 为例，镜像仓库请按实际发布环境设置：

```sh
export IMAGE_REGISTRY=registry.example.com/llm-token-stats
export IMAGE_TAG="$(python3 scripts/image_tag.py)"
export OBSERVER_IMAGE="$IMAGE_REGISTRY/llm-token-stats-observer:$IMAGE_TAG"
export CONSUMER_IMAGE="$IMAGE_REGISTRY/llm-token-stats-consumer:$IMAGE_TAG"

make wasm
docker build --platform linux/amd64 -f deploy/observer/Dockerfile -t "$OBSERVER_IMAGE" .
docker build --platform linux/amd64 -f deploy/consumer/Dockerfile -t "$CONSUMER_IMAGE" .
docker push "$OBSERVER_IMAGE"
docker push "$CONSUMER_IMAGE"
```

### 分发镜像与完整 Kubernetes 清单

```sh
make package DEPLOY_MODE=istio # Host 默认匹配全部合法 DNS 域名
# 只采集指定域名：
make package DEPLOY_MODE=istio PACKAGE_ARGS="--accepted-request-host api.company.com --accepted-request-host '*.company.com'"
# 指定目标集群、命名空间、StorageClass 和输出目录：
make package DEPLOY_MODE=istio PACKAGE_DIR=dist/target-package \
  PACKAGE_ARGS='--accepted-request-host api.company.com --namespace metering --cluster-name kind --storage-class standard'
# 需要离线携带 Kafka、Doris、Istio proxyv2 镜像时显式开启：
make package DEPLOY_MODE=istio PACKAGE_DIR=dist/package-with-dependencies \
  PACKAGE_ARGS='--accepted-request-host api.company.com --include-dependency-images'
```

`make package DEPLOY_MODE=istio` 交付采集和限流两个 Wasm 和 Observer、Consumer、usage-worker、Counter Service 四个应用镜像。可分别用 `make wasm-observer` 和 `make wasm-limiter` 构建对应插件。两个 Wasm 仅随镜像交付，应用镜像共用 `images/images.tar`，默认平台为 `linux/amd64`。增加 `--include-dependency-images` 时同时归档 Redis 8.6.1、Kafka 3.9.2、Doris 4.1.3 和 Istio proxyv2 1.13.5。

默认部署使用 Doris 直写。Kafka 的 broker、Consumer 和切换配置随包放在 `options/kafka/`。应用镜像归档包含 Consumer，供离线启用 Kafka 选项。默认部署需要在目标节点准备 Doris 镜像，启用 Kafka 时再准备 Kafka 镜像。Istio 复用已有网关。`manifest.json` 记录镜像及可选清单路径。

省略 `--accepted-request-host` 时，打包默认写入 `accepted_request_hosts: ["*"]`，匹配全部合法 DNS Host。显式提供参数时完整覆盖默认值，多个域名或模式重复传参，支持精确域名、`*.company.com`（任意层级子域名，不含根域名）和 `*`；通配符需加引号，避免被 Shell 展开。脚本在构建或导出镜像前校验并规范化名单，拒绝显式空名单、非法项、重复项、超限及非 ASCII 字符。规范化后的名单写入 `03_envoyfilter/envoyfilter.yaml` 的插件配置、`03_envoyfilter/config/gateway-observer.json` 和 `manifest.json`。

镜像构建使用本仓库 Kubernetes 测试所用的 host 网络，并传入代理环境变量；需要切换网络时可指定 `--build-network default`。服务镜像版本取自当前 Git tag / commit hash，Wasm 随 Observer 镜像分发。包内还包含镜像 ID、Wasm 摘要和全包文件校验和。输出目录非空时，打包脚本会拒绝覆盖，可通过 `PACKAGE_DIR` 指定新目录。

包内 `00_nstruction/` 包含 Namespace、Redis、Doris、建表配置和初始化 Job。`01_application/` 包含 Observer、Counter Service、usage-worker 和应用配置。配额管理示例见 `scripts/counter-service-client/`。`options/kafka/` 提供 Kafka Service 和 StatefulSet、topic 初始化 Job、Consumer Deployment 及其 ConfigMap 和 Secret，并提供切换 Observer 的 ConfigMap。全部清单均已渲染。

包内 `00_nstruction/migrations/` 提供按顺序执行的 `001_init.sql` 至 `004_observer_direct.sql`，以及 `upgrades/` 中的存量升级 SQL。库名按 `--database` 渲染，副本分配沿用目标库及集群策略。迁移与可选清单均纳入 `SHA256SUMS`。

启用归属查询 API 时，`service_lookup.credential_env` 只填写环境变量名 `METERING_SERVICE_LOOKUP_TOKEN`，真实密钥放入 `llm-token-stats-observer-lookups` Secret 的同名键；不要将密钥直接填进 `credential_env`。客户查询同理使用 `METERING_CUSTOMER_LOOKUP_TOKEN`，URI 为空时无需提供凭据。修改 ConfigMap / Secret 后重启 Observer。

Kafka 默认使用 24 分区、单副本，数据保留 72 小时。存储默认使用集群 StorageClass，可通过 `--storage-class` 和 `--observer-storage`、`--kafka-storage`、`--doris-fe-storage`、`--doris-be-storage` 调整。分发配置使用明文 Kafka、Doris root 空密码和 `dev` 环境标识，适用于受控开发环境。生产环境的独立基础设施和认证配置见下文。

部署复用目标集群已有的 Istio 和网关。打包不访问 Kubernetes，也不读取当前 context，不绑定 Pod 名称、UID 或副本数。通过 `--gateway-namespace` 和可重复的 `--gateway-label KEY=VALUE` 指定目标工作负载，默认 `istio-system`、`istio=ingressgateway`；显式标签替换默认选择器，多个标签同时匹配。部署步骤见[离线包部署手册](offline-deployment.md)。目标网关需显式设置 `ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false` 并完成一次滚动，保留 Envoy outbound 集群的 mTLS 下载；此开关影响该网关上的所有 ECDS 远程 Wasm，部署前核对其他插件。

包内的 `03_envoyfilter/envoyfilter.yaml` 是启用采集的清单。目标命名空间、工作负载标签和资源名记录在 `manifest.json`，需要重新渲染时可使用 `03_envoyfilter/config/gateway-observer.json`。包内清单按工作负载标签匹配。在 Istio 根配置命名空间部署时，其他命名空间的同标签网关也可能匹配。应用前确认所有匹配的网关代理均兼容 ECDS。

### GitHub Release 下载包

[构建检查](../.github/workflows/collection.yaml)和[发布工作流](../.github/workflows/release.yaml)仅在推送 `v*` tag 时触发。普通分支推送与 PR 不触发，也不配置手动启动入口。发布工作流检出该 tag，运行 `make test` 和 `make package DEPLOY_MODE=istio`，校验包内摘要，压缩后上传到该 tag 的 GitHub Release。当前发布平台为 `linux/amd64`，使用 Go 1.25.0 和 TinyGo 0.40.1；无需镜像仓库或额外 PAT，发布使用工作流自带的 `GITHUB_TOKEN` 和 `contents: write` 权限。

Release 默认携带 Observer、Consumer、usage-worker 和 Counter Service 镜像，以及两个 Wasm，提供默认 Doris 清单和 `options/kafka/` 可选清单，不携带 Redis、Kafka、Doris、Istio proxyv2 镜像。目标环境需能拉取或预先导入依赖镜像。

GitHub Runner 无需访问目标 Kubernetes 集群，也不需要 Pod 身份；业务域名参数可按需限定，省略时匹配全部合法 DNS Host。在仓库 Settings → Secrets and variables → Actions → Variables 配置以下 Repository variables：

| Variable | 格式与用途 |
| --- | --- |
| `RELEASE_ACCEPTED_REQUEST_HOSTS` | 可选，业务 Host 的 JSON 字符串数组，如 `["api.company.com", "*.company.com"]`；未配置时默认 `["*"]` |
| `RELEASE_GATEWAY_LABELS` | 可选，网关标签的 JSON 字符串数组，如 `["app=ai-gateway"]`；默认 `["istio=ingressgateway"]` |
| `RELEASE_NAMESPACE` | 可选，采集命名空间，默认 `metering` |
| `RELEASE_GATEWAY_NAMESPACE` | 可选，网关命名空间，默认 `istio-system` |
| `RELEASE_ENVOYFILTER_NAME` | 可选，默认 `llm-token-stats-envoyfilter-wasm`；同一命名空间多网关独立配置时须使用不同名称 |
| `RELEASE_STORAGE_CLASS` | 可选，StorageClass 名称；未配置时使用目标集群默认值 |

网关扩容或 Pod 重建不需要修改发布参数；命名空间和标签需与目标部署约定一致。

将工作流和脚本提交到 GitHub 后，基于包含这些文件的提交创建并推送 tag：

```sh
git tag v0.1.0
git push origin v0.1.0
```

待发布 tag 必须包含发布工作流和脚本。发布参数从上述 Repository variables 读取，未设置的可选参数使用表中默认值；域名、工作负载标签和命名空间都按现有打包契约校验。

成功后，在仓库 Releases 对应版本的 Assets 下载 `llm-token-stats-<tag>-linux-amd64.tgz`、`SHA256SUMS`、`manifest.json` 和 `DOWNLOAD.md`。解压后，按 `package/README.md` 中的顺序部署。GitHub Release 单个附件必须小于 2 GiB；压缩包超过 1900 MiB 时，工作流上传 `.tgz.part000`、`.tgz.part001` 等分卷。下载全部附件到同一空目录，按该 Release 的说明校验、合并和解压，再执行包内 `package/README.md` 中的部署命令。[附件大小限制](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases#storage-and-bandwidth-quotas)

工作流先创建草稿并上传全部附件，上传成功才发布；含短横线的 tag（如 `v0.1.0-rc.1`）标记为预发布。已有 Release 时拒绝覆盖。上传失败可能留下草稿，删除该草稿后可以重跑；已发布版本的变更使用新 tag。构建失败时查看 Actions 日志，发布成功不代表生产部署验收完成。

### Wasm 打包、下载与摘要

Observer 镜像将同一份 `dist/gateway-observer-v1.wasm` 放在 `/usr/share/metering/wasm/gateway-observer-v1.wasm`。根目录 `.dockerignore` 只放行这份 Wasm，不将其他构建产物送入镜像。网关复用已有 Istio 镜像，通过 Observer 下载插件；插件随 Observer 镜像发布，无需独立 Deployment。

生产配置可启用以下下载服务；省略 `wasm_download` 时保留原有行为：

```json
"wasm_download": {
  "listen": ":9093",
  "file": "/usr/share/metering/wasm/gateway-observer-v1.wasm"
}
```

Observer 每个副本独占 RWO PVC（默认 20Gi），使用 SQLite 保存已刷盘的事件。直写模式在 Doris 批次完成凭据可见后回收，Kafka 模式在 Kafka 确认后按记录回收；刷盘前故障仍可能漏采。通过 `metering_spool_pending_events`、`metering_spool_pending_bytes`、`metering_spool_oldest_age_ms` 观察积压，通过 `metering_producer_dropped_total`、对应目标的 `metering_spool_doris_retry_total` 或 `metering_spool_kafka_retry_total` 和 `metering_spool_reclaimed_total` 区分入口损失、投递重试和回收。

从旧 Deployment 升级时先创建 headless Service 和 StatefulSet，保留旧业务 Service 的选择器。等待新 Pod Ready，通过其独立地址发送采集并确认刷盘、回收，再将原业务 Service 选择器切换到 `app=llm-token-stats-observer-spool`。同步更新按 Pod 标签匹配的网格和网络策略。等旧 Pod 的活动观察和在途记录清零再下线旧 Deployment。缩容前先让目标序号停止接收新连接、排空活跃流和磁盘积压，再减少副本数并保留 PVC。删除 PVC 会删除其中的待发事件。

下载接口为 `GET/HEAD /wasm/gateway-observer-v1.wasm`，仅提供这一文件，默认集群地址为 `http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm`。下载服务不调用 Kafka，最多允许 8 个并发下载，超限返回 503；读头超时为 3 秒，写超时为 30 秒。启用下载服务后，文件不可读、Wasm 文件头非法或端口绑定失败都会阻止 Observer 启动。

启动本地栈后，下载并核对实际内容；生产可先在另一个终端执行 `kubectl -n metering port-forward service/llm-token-stats-observer 19093:9093`，再使用相同命令：

```sh
curl --noproxy '*' --fail --output dist/gateway-observer.download.wasm \
  http://127.0.0.1:19093/wasm/gateway-observer-v1.wasm
sha256sum dist/gateway-observer-v1.wasm dist/gateway-observer.download.wasm
```

两份摘要必须相同。渲染器读取打包时使用的同一份 Wasm，计算 `code.remote.sha256`，并配置 HTTP 下载集群和 5 秒下载超时，不额外重试。

Wasm 使用固定版本 Envoy 的 ECDS 原生远程加载；目标网关关闭 Agent 下载转换后使用现有 outbound 集群。首次下载时监听器直接使用 Lua 默认配置透传，缓存缺失 NACK 后需显式重推激活插件；逐请求转发不触发下载。

推送完成后记录两个服务镜像的仓库 digest，部署时使用完整的 `仓库地址@sha256:摘要`：

```sh
docker image inspect --format '{{json .RepoDigests}}' "$OBSERVER_IMAGE"
docker image inspect --format '{{json .RepoDigests}}' "$CONSUMER_IMAGE"
```

Kafka、Doris 使用基础设施镜像；Fixture 由本地 Compose 挂载编译产物运行，无需发布生产镜像。

## Kubernetes 生产部署

以下步骤使用源码模板部署 Kafka 链路。Doris 直写使用[直写配置和切换步骤](collection-components.md#observer-直写-doris)，完整验收见[生产验收清单](production-acceptance.md)。

按以下顺序部署：网关与鉴权 → Kafka / Doris → 数据库迁移 → 配置与 Secret → Consumer → Observer → 网关 Wasm 灰度启用。下面的命令用于在实际集群中渲染和发布采集组件，执行前需将地址、账号、镜像及容量替换为实际环境的值。

### 1. 准备网关与基础设施

| 组件 | Kubernetes 部署要求 |
| --- | --- |
| Istio / Envoy | 使用已验证的网关版本，准备独立灰度网关 Deployment；确保 `istio: ingressgateway` 标签与过滤器选择器一致。初始网关使用 2 Worker，实际并发数与热更新资源需验收 |
| ext_authz / Auth | 通过现有网关鉴权配置接入，独立负责业务访问判定；在 Wasm 读取前保留 api_key_header 配置的原始凭据头，采集不使用其身份元数据；Fixture 不用于生产 |
| Kafka | 使用平台维护的有持久卷、多 Broker 的集群或托管服务；配置 TLS / SASL、ACL 和监控。仓库未提供生产 Kafka 集群安装清单 |
| Doris | 使用 Doris Operator 或独立 FE / BE 集群，配置持久卷、备份、副本、动态分区与独立账号；[doris.yaml](../deploy/doris/doris.yaml) 是单节点开发样例 |
| 网络与身份 | 网关访问 Observer gRPC（9090）和 Wasm HTTP 下载（9093）；Observer 仅生产指定 topic；Consumer 消费指定 topic/group，并访问 Doris SQL 和 Stream Load。通过 NetworkPolicy 与网格授权限制来源，放通必要 DNS 与基础设施流量 |

本文服务模板使用 `metering` 命名空间，网关过滤器使用 `istio-system`。如果环境使用其他名称，需要同步修改模板、服务 DNS、Wasm 的 `observer_cluster`，以及渲染参数 `--wasm-url`、`--wasm-cluster`。

请按现有 Istio 安装方式为 `metering` 配置 sidecar 注入和 mTLS。Observer 自身的 gRPC 和下载 HTTP 监听不提供 TLS，网关到 Observer 的认证与加密由网格承担；这些网格和网络策略需要另行配置，模板不会自动创建。

### 2. 初始化 Kafka 与 Doris

在具有管理权限的 Kafka 客户端环境创建 topic。`KAFKA_BOOTSTRAP` 是真实集群地址，`--command-config` 指向安全挂载的客户端认证配置：

```sh
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" \
  --command-config /run/secrets/kafka/admin.properties \
  --create --if-not-exists --topic llm-metering-events \
  --partitions 24 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=259200000 --config cleanup.policy=delete

kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" \
  --command-config /run/secrets/kafka/admin.properties \
  --describe --topic llm-metering-events
```

上述副本配置需要至少 3 个可用 Broker；24 分区是容量验收初值。同一采集部署周期不在线调整分区数。为 Observer 配置 topic 生产权限，为 Consumer 配置 topic 消费和 group 权限；现有 topic 的参数要另行核对，`--if-not-exists` 不会更新已有配置。

Doris 新库按 `001 → 002 → 003` 的顺序执行迁移。表和物化视图的副本分配采用目标库及集群策略，执行前核对实际 BE 数量、标签和存储资源。SQL 保留各表原有的固定分桶数，动态分区沿用表的分桶设置。

```sh
# 在能够连接 FE SQL 的管理环境执行；认证配置由 Secret 安全提供。
for migration in 001_init.sql 002_consumer_coordination.sql 003_usage_summaries.sql; do
  mysql --defaults-extra-file=/run/secrets/doris/admin.cnf --default-character-set=utf8mb4 \
    --init-command="SET time_zone = 'Asia/Shanghai'" < "migrations/doris/metering/$migration" || exit 1
done
mysql --defaults-extra-file=/run/secrets/doris/admin.cnf \
  -e 'SHOW BACKENDS; SHOW TABLES FROM metering; USE metering; SHOW DYNAMIC PARTITION TABLES;'
```

直接执行上述命令会初始化 metering 库。如需使用其他库，先通过 `python3 scripts/render_doris_sql.py --database 库名 SQL文件` 渲染全部迁移，并同步修改 doris.database 与 DSN 中的数据库名。标识符必须以字母开头，只能包含字母、数字和下划线，最多 64 字符。确认所有迁移成功后，再部署 Consumer。

三个脚本直接定义最终模型，不提供历史补丁或旧开发库兼容迁移；已有旧结构需选择隔离空库重新初始化，工具不会自动删库。`CREATE TABLE IF NOT EXISTS` 不会转换已有表。所有 FE 都应持久化 `dynamic_partition_enable=true`，并确认 BE 为 Alive、当天及所需历史日期的分区已存在。副本、分桶等生产参数需逐项审查；仅修改副本数不足以完成容量验收。

明细按北京时间请求日期分区，保留前 12 个完整自然月加当月。003 创建小时、日和月物化视图。每小时刷新当天的用量，每天由 usage-worker 生成昨日统计并修正有通知的历史日期。执行迁移只建对象，实际刷新由 CronJob 或单次任务触发。

### 3. 准备服务配置与 Secret

```sh
kubectl create namespace metering --dry-run=client -o yaml | kubectl apply -f -
cp configs/observer.production.example.json "$DEPLOY_DIR/observer.json"
cp configs/consumer.production.example.json "$DEPLOY_DIR/consumer.json"
cp configs/gateway-observer.example.json "$DEPLOY_DIR/gateway-observer.json"
```

修改这三份配置，并保持采集配置版本一致：

| 配置 | 必须确认的内容 |
| --- | --- |
| Observer | Kafka Broker、CA 和认证环境变量名；`accepted_config_versions`、`accepted_adapter_ids`；固定 `cluster_name`、`deployment_environment`（prd/stg/dev）及两个查询 URI；资源预算；`wasm_download` 的镜像内路径与下载端口 |
| Consumer | 同一 Kafka topic、稳定的 `group_id`、历史配置版本登记；Doris Stream Load 入口 `fe_url`；攒批大小与时间 |
| Wasm | `accepted_request_hosts`；规则 `route_name`（当前为 `*`，忽略路由名）、方法、精确路径、`adapter_id`、`config_version`、Observer cluster；保持默认关闭，通过渲染器显式启用 |

`fe_url` 指定首次 Stream Load 请求的入口，生产环境可填写固定 ELB 地址。Consumer 信任每一跳返回的 `Location`，允许通过 307/308 跨主机、跨端口跳转，并向目标发送 `DORIS_DSN` 中的用户名、密码和完整批次数据。所有目标都须能从 Consumer 所在网络访问。跳转最多三次，必须保留 PUT，仅接受带主机名且无内嵌凭据的 HTTP(S) 地址，每一跳均禁止 HTTPS 降级到 HTTP。升级配置时删除 `allowed_load_hosts`，严格配置解析会拒绝此旧字段。

首次使用新 consumer group 时，系统会登记 Kafka earliest。接管缺少起点记录的旧组时，需要明确指定 `initial_offsets`；不要随意更换 group 或跳到 latest。

由 Secret 管理系统在本地受保护目录准备以下文件，不把凭据填入 JSON 或提交仓库：

| 文件示例 | 内容 |
| --- | --- |
| `.private/secrets/kafka-ca.crt` | Kafka CA 证书 |
| `.private/secrets/observer-kafka-username`、`observer-kafka-password` | Observer 的 SASL PLAIN 账号与密码，无额外换行 |
| `.private/secrets/consumer.env` | Consumer 的 Kafka 与 Doris 凭据，键名见下例；文件权限设为 `0600` |

`consumer.env` 格式如下，所有占位值需由真实凭据替换：

```dotenv
KAFKA_USERNAME=替换为Consumer账号
KAFKA_PASSWORD=替换为Consumer密码
DORIS_DSN=用户名:密码@tcp(doris-fe.doris.svc.cluster.local:9030)/metering?timeout=10s&readTimeout=30s&writeTimeout=10s&interpolateParams=true&time_zone=%27Asia%2FShanghai%27
```

Doris 的 SQL 查询与 HTTP Stream Load 统一使用 DSN 中的用户名和密码，不再读取 `DORIS_USER`、`DORIS_PASSWORD`。使用独立账号，授予采集表所需的查询与写入权限。生产 DSN 应显式包含连接和读写超时。usage-worker 逐项采用 DSN 中的 `timeout`、`readTimeout`、`writeTimeout`，缺省项分别使用 5 秒、30 秒、30 秒；显式 `0s` 按 MySQL 驱动语义关闭对应超时。服务固定将 SQL 会话及 Go Location 设为 Asia/Shanghai，覆盖 DSN 中其他时区设置，示例 DSN 也使用相同设置；密码遵循 MySQL 驱动的 DSN 语法，不额外进行 URL 编码，开发环境仍支持空密码。迁移需单独执行，服务不会代为运行。Kafka 如需客户端证书，在配置中增加 `cert_file`、`key_file`，并将对应文件加入下述 TLS Secret。

升级时从 Doris JSON 对象删除 `username_env`、`password_env`，否则严格配置校验会拒绝启动；Kafka 的同名字段继续保留。配套更新 ConfigMap、Secret 和 Consumer 镜像，并重建 Pod 加载 DSN；凭据在进程初始化时读取，运行期间不热更新。回滚时配套恢复旧镜像与旧配置。

```sh
export SECRET_DIR="$PWD/.private/secrets"

kubectl -n metering create secret generic llm-token-stats-kafka-tls \
  --from-file=ca.crt="$SECRET_DIR/kafka-ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create secret generic llm-token-stats-kafka-sasl \
  --from-file=username="$SECRET_DIR/observer-kafka-username" \
  --from-file=password="$SECRET_DIR/observer-kafka-password" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create secret generic llm-token-stats-consumer-credentials \
  --from-env-file="$SECRET_DIR/consumer.env" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n metering create configmap llm-token-stats-observer \
  --from-file=observer.json="$DEPLOY_DIR/observer.json" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create configmap llm-token-stats-consumer \
  --from-file=consumer.json="$DEPLOY_DIR/consumer.json" \
  --dry-run=client -o yaml | kubectl apply -f -
```

### 4. 部署 Consumer 与 Observer

使用构建时记录的真实 digest 替换以下示例值。部署模板已配置探针、资源预算和只读配置 / 证书挂载；私有仓库需要在集群配置 `imagePullSecrets`。

```sh
export OBSERVER_IMAGE_DIGEST='registry.example.com/llm-token-stats/llm-token-stats-observer@sha256:替换为实际摘要'
export CONSUMER_IMAGE_DIGEST='registry.example.com/llm-token-stats/llm-token-stats-consumer@sha256:替换为实际摘要'

python3 - <<'PY'
import os
import re
from pathlib import Path

target = Path(os.environ['DEPLOY_DIR'])
for component in ('observer', 'consumer'):
    image = os.environ[f'{component.upper()}_IMAGE_DIGEST']
    if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image):
        raise SystemExit(f'{component}: 请填写真实镜像 digest')
    manifest = Path(f'deploy/{component}/{component}.yaml').read_text()
    manifest = manifest.replace(f'REPLACE_{component.upper()}_IMAGE_DIGEST', image)
    (target / f'{component}.yaml').write_text(manifest)
PY

kubectl apply -f "$DEPLOY_DIR/consumer.yaml"
kubectl -n metering rollout status deployment/llm-token-stats-consumer --timeout=5m
kubectl apply -f "$DEPLOY_DIR/observer.yaml"
kubectl -n metering rollout status statefulset/llm-token-stats-observer --timeout=5m
kubectl -n metering get pods,svc
```

模板默认部署 2 个 Observer 副本和 1 个 Consumer 副本。扩容 Consumer 时保持同一 group，实际并行度受 topic 分区数限制；扩容 Observer 时，还需检查 HTTP/2 长连接的负载分布。

配置或 Secret 更新后，分别使用 `kubectl -n metering rollout restart statefulset/llm-token-stats-observer` 和 `kubectl -n metering rollout restart deployment/llm-token-stats-consumer` 重启对应服务。升级配置版本时，先让 Observer 同时接受新旧版本，再更新网关；Consumer 需保留在线数据窗口内的历史注册信息。

### 5. 核对下载服务并按工作负载渲染 Wasm 配置

确认所有 Observer 副本都已使用目标镜像，且下载内容与发布产物的摘要一致后，再通过现有 Istio 发布配置准备独立灰度网关。保留已有网关的镜像、服务、端口、路由、鉴权与网格设置。以下假设灰度网关的 Deployment 名为 `istio-ingressgateway-canary`，请按实际名称替换：

```sh
export GATEWAY_DEPLOYMENT=istio-ingressgateway-canary
kubectl -n istio-system rollout status deployment/"$GATEWAY_DEPLOYMENT" --timeout=5m
kubectl -n istio-system get pods -l istio=ingressgateway -o wide

# 从 Observer StatefulSet 选取一个实际 Pod，替换名称。
export GATEWAY_POD=替换为灰度网关Pod名

python3 scripts/render_gateway_filter.py \
  --config "$DEPLOY_DIR/gateway-observer.json" \
  --wasm-file dist/gateway-observer-v1.wasm \
  --wasm-url http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm \
  --wasm-cluster 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local' \
  --gateway-label app=istio-ingressgateway-canary \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary \
  --gateway-namespace istio-system \
  --output "$DEPLOY_DIR/envoyfilter.disabled.yaml"
kubectl apply -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
```

渲染器验证配置和 Wasm 产物，计算文件 SHA-256，默认使用固定名称 `llm-token-stats-envoyfilter-wasm`，不自动追加摘要。渲染和打包均可通过 `--envoyfilter-name` 指定名称；同一命名空间多网关需要独立配置时，须显式使用不同名称，例如 `llm-token-stats-envoyfilter-wasm-canary`。名称必须以 `llm-token-stats-` 开头并符合不超过 63 字符的 DNS 标签规则。启用态、关闭态与版本更新使用同一名称，修改选择器会更新同名对象。上述源码渲染保留代理 `metadata.NAMESPACE` 匹配，即使资源位于 Istio 根配置命名空间，也只作用于目标命名空间；上例的 `app=istio-ingressgateway-canary` 必须替换为已有灰度工作负载的实际启动标签。

`gateway_instance_id` 由 Wasm 在插件启动时读取 Envoy 的 `node.metadata.NAMESPACE` 和 `node.metadata.NAME`，组合为 `namespace/pod-name`；配置 JSON 不再接受此字段。Istio 1.13.5 默认提供这两项元数据，身份读取无需额外修改网关 Pod 模板；ECDS 下载转换开关仍须按部署要求设置。多个副本共享同一 EnvoyFilter，各自读取实例名称，扩容或重建后无需重新渲染。标识不包含 Pod UID，同名 Pod 重建后标识不变；跨集群分析需结合 `cluster_name`。身份缺失、非法或组合后超过现有协议的 128 字节上限时停止该插件采集，增加 `metering_gateway_identity_unavailable_total`，业务继续放行；不截断名称、不回退到固定值，也不读取客户端请求头。

从源码部署时，先渲染 [EnvoyFilter 模板](../deploy/gateway/envoyfilter.yaml) 再发布。使用离线包时，可在目标网关和 Observer 就绪后应用已渲染的 `03_envoyfilter/envoyfilter.yaml`。

当前仅采集 `POST /v1/chat/completions`，不限制 VirtualService、HTTP 路由名或域名。入口使用以下规则，`route_name: "*"` 接受任意路由名及路由名不可读的情况，无需配置路由 metadata：

```json
{
  "routes": [{"route_name": "*", "enabled": true, "methods": ["POST"], "paths": ["/v1/chat/completions"], "adapter_id": "chat_completions_v1"}]
}
```

方法必须为 `POST`，路径去掉查询串后精确匹配，不做额外 URL 解码或大小写转换。其他方法和路径（包括尾斜杠、子路径）均会被忽略，不读取正文、不建立观察流，也不发送事件。`*` 只能作为完整的 `route_name` 值，不表示路径或其他字段也支持通配。采集时，全局和规则开关都必须开启。

配置中的 `route_name: "*"` 只用于筛选请求。事件的 `route_name` 记录请求头阶段可读的真实 Envoy HTTP 路由名；路由名缺失、超过 128 UTF-8 字节或无效时，记录为 `unknown`，不使用通配值或计量 metadata 替代。该字段仅用于诊断和审计，不作为客户归属、服务接纳、身份一致性或价格依据，也不代表 VirtualService 名称或实际后端。

`adapter_id` 取自命中规则；配置服务查询后，Observer 从接口或有效缓存获取服务和供应商的 ID 与名称。URI 为空时，Istio 从上游 cluster 解析 `namespace/name` 作为服务名，其他服务和供应商字段为空。配置仍支持精确路由名筛选，并按配置顺序选择第一个命中路由名的规则。

采集范围统一由 Wasm 顶层 `accepted_request_hosts` 决定，支持精确域名、`*.example.com` 和 `*`。后缀通配匹配任意层级子域名，不含根域名；`*` 仅匹配合法 DNS Host。请求 `:authority` 先拒绝非 ASCII 字符，再转小写并去端口和末尾点，不使用转发头。缺失、非法或不匹配的 Host 直接透传，不读取凭据、不建立观察流、不缓存或改写正文；名单缺省或为空时全部不采集。Observer / Consumer 不维护服务或 Host 白名单；旧 `accepted_service_ids`、`accepted_routes` 等字段会被严格配置解析拒绝，配置版本、适配器和事件状态一致性仍会校验。未映射事件仍可保留质量诊断。

功能尚未上线，协议、代码、配置和新开发库统一使用当前格式，不接纳旧格式消息，也不双写旧表。001 定义明细及诊断视图，002 定义消费协调与恢复事实，003 定义小时、日和月物化视图及刷新状态。旧结构库无法通过 CREATE IF NOT EXISTS 直接升级，使用隔离空库和独立 topic/group 重新初始化。

已有 008 版本库升级日月汇总时，先暂停 usage-worker，等待刷新任务全部结束。确认待回算日期仍有原始分区并备份历史汇总，再执行 [009_usage_summary_names.sql](../migrations/doris/upgrades/009_usage_summary_names.sql)。脚本会删除并重建日月物化视图、清空刷新状态。随后依次执行 010 和 011 迁移。启动新版 usage-worker 后只能从保留的原始数据重新汇总。

升级前暂停 usage-worker，等在途任务结束。009 版本库先执行 [010_usage_hourly.sql](../migrations/doris/upgrades/010_usage_hourly.sql)。已完成 010 的库执行 [011_request_hourly.sql](../migrations/doris/upgrades/011_request_hourly.sql)，再更新 Worker 和每小时运行的 CronJob。011 保留用量汇总和刷新状态，扩展请求诊断视图并创建请求小时汇总。

已完成 011 的库执行 [012_hourly_realtime.sql](../migrations/doris/upgrades/012_hourly_realtime.sql) 增加实时与合并查询视图。012 无需暂停 Worker 或重建汇总。查询示例见[实时小时统计](../scripts/sql/query_hourly_realtime.sql)。

Istio 的[可选认证过滤器](spec/api-key-auth.md#istio-可选认证)默认关闭。启用服务查询前，按[身份来源](spec/identity-lookup.md#身份来源)核对 Observer 与 Counter Service 的配置和凭据，并按返回的服务名称配置 Token 规则。

Bearer 仅临时用于归属查询。未配置客户查询且无认证身份，或客户查询失败时归属未知；即使用量为 known，身份也为 invalid、usage_eligible=false。启用 HTTP/HTTPS 查询并成功解析后按冻结的客户归属和名称生成事件。使用以下命令检查实际代理配置：

```sh
istioctl proxy-config all "$GATEWAY_POD" -n istio-system -o json \
  > "$DEPLOY_DIR/gateway-config-dump.json"
```

确认过滤器顺序为 ext_authz → Wasm → router，且远程 Wasm 已加载成功。检查 HTTP 下载集群 `outbound|9093||llm-token-stats-observer.metering.svc.cluster.local` 和 HTTP/2 采集集群 `outbound|9090||llm-token-stats-observer.metering.svc.cluster.local` 是否均存在，并确认网格 mTLS、网络策略和授权允许访问相应端口。集群名称以实际服务发现结果为准；仅凭 Service 已创建或健康探针成功，无法确认下载和采集链路已就绪。

使用 Istio `outbound|端口||服务DNS` 集群时，插件自动将 gRPC authority 设置为 `服务DNS:端口`，保留路由集群与 mTLS/SNI。自定义 ext_authz 配置也应显式设置 `grpc_service.envoy_grpc.authority` 为有效服务 DNS，不能让带 `|` 的集群名作为 HTTP/2 authority。

### 6. 启用、验证与回退

完成[验收清单](archive/gateway-collection-design-closure.md)中 G0 / G1 的环境、鉴权与协议验证后，从源码仓库运行以下命令启用采集：

```sh
python3 scripts/render_gateway_filter.py \
  --config "$DEPLOY_DIR/gateway-observer.json" \
  --wasm-file dist/gateway-observer-v1.wasm \
  --wasm-url http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm \
  --wasm-cluster 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local' \
  --gateway-label app=istio-ingressgateway-canary \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary \
  --gateway-namespace istio-system \
  --enable \
  --output "$DEPLOY_DIR/envoyfilter.enabled.yaml"
kubectl apply -f "$DEPLOY_DIR/envoyfilter.enabled.yaml"
```

上述源码渲染命令通过代理版本条件排除已复现崩溃的 Istio 1.13.x。隔离测试固定为 `istio/proxyv2:1.13.5` / Envoy 1.21.3-dev，测试入口单独匹配该版本。该历史版本仅用于隔离评估，生产需选择受支持的完整版本组合完成验收。[ECDS 验证记录](verification/envoyfilter-ecds-verification.md)

目标网关需在 Pod 注解中保留 ECDS 指标，合并到既有 `proxy.istio.io/config`，不要覆盖其他代理设置：

```yaml
proxy.istio.io/config: |
  proxyStatsMatcher:
    inclusionRegexps:
      - ".*extension_config_discovery.*"
```

目标网关首次迁移时，先仅调整相应 Deployment 并等待滚动完成（替换 CONTEXT 和目标 Deployment 名称）：

```sh
kubectl --context CONTEXT -n istio-system set env deployment/目标网关 \
  ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false
kubectl --context CONTEXT -n istio-system rollout status deployment/目标网关
python3 scripts/reload_gateway_filter.py --context CONTEXT \
  --gateway-namespace istio-system \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary
```

启用清单使用 ECDS、`nack_on_code_cache_miss: true` 和 Lua 透传默认配置，监听器不等待下载。首次缓存缺失先 NACK 并后台下载；旧版 Istiod 不会因此自动重推。命令最多等待 120 秒、每 15 秒重推一次，覆盖下载失败后的 10 秒负缓存；不会重启网关。命令只原子更新指定过滤器的扩展名称和订阅名称，不改 Wasm 参数或 VM 初始化配置，并用 resourceVersion 防止覆盖并发修改。ECDS 内部名称与配置/重推 revision 隔离；Kubernetes EnvoyFilter 名称保持固定，以规避旧 Envoy 复用已失效监听器上下文的问题。超时或配置错误返回非零，保留旧有效配置或透传状态。更新被拒绝时不会自动将已激活的旧 Wasm 切换为 Lua。

EnvoyFilter 全部使用块式 YAML，插件参数位于 `google.protobuf.Struct.value` 内，也是 YAML。渲染器的独立 `--config` 输入仍使用 JSON；新 Wasm 支持严格 JSON 和有界 Protobuf Struct，保持 `schema_version=1`。YAML 语法由清单解析与准入检查；VM 内不运行依赖 panic/recover 的 YAML 解析器。Struct 解码无反射、有深度和节点界限，拒绝重复键、非法 UTF-8、非整数/非有限数及错误字段类型，保留 64 KiB 配置上限。先更新 Observer 中的新 Wasm 和匹配摘要，再发布 YAML 参数清单。构建使用 TinyGo `-buildmode=wasi-legacy`，保留 Proxy-Wasm 回调生命周期，禁止命令入口返回时调用 `proc_exit`；CI 使用相同参数。

通过灰度入口发送已授权的 JSON / SSE 测试请求，检查业务响应、Observer / Consumer 的 `/metrics`、Kafka group lag，以及 Doris 中对应的 `events_raw`、`requests` 和 `consumer_batch_receipts`。

Observer 健康端口为 `9091`，Consumer 为 `9092`，均提供 `/livez`、`/readyz`、`/metrics`，可从受控终端通过 `kubectl port-forward` 访问。`readyz` 成功后，还需确认真实请求已经入库。

Consumer 按分区攒批，默认达到 5000 条、4 MiB 或等待 15 秒时写入；三个可配置上限分别为 20000 条、16 MiB、10 分钟，默认值保持不变。长时间攒批不阻止分区移交或等待缓冲清空后才巡检，撤销的未提交数据由新消费者从 Kafka 重放。批次字节预算不等于进程内存限制，需结合分区数和冻结编码开销配置资源。Doris 不可用时，Consumer 暂停相应分区并保留冻结批次；遇到未知 schema 时也会暂停，不会跳过。恢复位置落后于 Kafka earliest 时，系统会记录缺口并暂停，需按[恢复说明](collection-components.md#consumer-恢复与统计边界)处理，不能跳到 latest 掩盖数据丢失。

Consumer 单批执行预算为 300 秒，覆盖冻结编码、多表导入、可见性核验和 Kafka offset 提交；攒批等待单独计算。每次 Stream Load 服务端超时为 30 秒，HTTP 客户端总超时为 60 秒；外层处理轮次预算为 330 秒，Kafka 再均衡超时为 360 秒。成功后立即继续，慢库或故障时可能延后其他分区处理及分区移交；退出仍取消在途操作。MySQL DSN 模板使用建连 10 秒、读取 30 秒、写入 10 秒，已有部署需同步更新 Secret 并重建 Consumer Pod。

Observer 只提供当前镜像内的一个 Wasm 版本。升级时，先发布 Observer，等待所有副本的下载摘要一致，再更新网关的 URL 和摘要配置。滚动升级期间，按旧摘要下载可能失败，采集允许暂时缺失；已加载的插件可以继续运行，但旧网关重启后不保证还能下载到旧文件。

首次启用、下载服务恢复、网关重启或扩容后，执行上述显式重推命令并核对采集效果。原样重复 apply 同一配置不保证触发 ECDS 重推；本项目不安装自动恢复控制器。版本回退时，先恢复对应的 Observer 镜像，再恢复对应的网关配置。

需要立即停止采集时，重新应用同一工作负载的关闭配置。关闭态直接使用 Lua 透传，不依赖 Wasm 下载、摘要或初始化：

```sh
kubectl apply -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
# 必要时移除采集过滤器，并核验原有鉴权和业务路由仍有效。
kubectl delete -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
```

同一命名空间中匹配标签的网关副本共用一个 EnvoyFilter，实例身份由各自运行时读取。升级时先按旧包清单删除按 UID 命名或固定名为 `gateway-observer` 的旧过滤器，再安装新版，避免重复采集；这会有短暂采集中断。命名空间和资源名不变时，修改选择器会更新同一个 EnvoyFilter。需要并存时为不同工作负载指定不同资源名和互斥标签。旧 JSON 中的 `gateway_instance_id` 已移除，配置必须与新版 Wasm 配套发布。关闭配置直接透传。启用态通过 ECDS 与 Lua 默认配置隔离加载等待和配置拒绝，但不承诺 Envoy 进程崩溃、OOM 等宿主故障下仍可转发。

本地集成结果仅覆盖本地环境。扩大灰度前，需在真实环境验证共享传输、解析和故障恢复；生产验收还包括性能、数据质量和回退检查。资源与容量目标见[当前实现方案](spec/gateway-collection.md)，已有本地证据见[验证记录](verification/gateway-collection-verification.md)。
