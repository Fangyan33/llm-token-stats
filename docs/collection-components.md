# 网关采集组件运行说明

业务请求由网关直接转发给模型服务。采集在旁路进行，失败时允许漏采，业务继续转发。Wasm 将数据分片发送给 Observer，Observer 解析后把事件写入本地 SQLite 队列。

离线包支持两种投递方式。

- **直写 Doris（默认）** 时，Observer 从本地队列取出事件，分批写入 Doris。
- **通过 Kafka 投递**时，Observer 把事件发往 Kafka。Consumer 写入 Doris，确认数据可查后再提交 offset。

一次请求可能产生开始事件 `request_started` 和结果事件 `usage_observed`。未知值保留为 `null/unknown`。

复现命令、故障处理和资源释放检查见[本地验证记录](verification/gateway-collection-verification.md)，实际镜像 digest 见[镜像记录](../deploy/local/images.lock.json)。

## 读懂采集日志里的几个术语

| 术语 | 排查问题时怎么理解 |
| --- | --- |
| 一次观察 | 网关对一次业务请求的采集过程，用 `observation_id` 标识。观察提前结束时，业务请求仍可继续 |
| 共享流 | Wasm 和 Observer 之间的 gRPC 连接上承载多次观察的流。单次观察结束时无需关闭共享流 |
| ACK | 接收方对特定消息或批次的确认。收到传输 ACK 时，数据可能还没写入 Doris |
| 定稿 | Observer 根据已收到的数据确定最终事件内容。之后到达的查询结果不会改写该事件 |
| 冻结批次 | 固定本批处理的记录范围和内容。重试时沿用同一批数据，避免把新记录混入旧批次 |
| 确认可见 | 写入后再检查 Doris 能否查到预期记录。只收到写入请求的响应还不够 |
| 日期通知 | 说明哪一天的数据发生了变化，供汇总任务决定需要重算哪些日期 |

## 如何确定服务和客户归属

当前已删除 application_id。Wasm 按 `api_key_header` 有序候选提取临时 api_key（Authorization 剥离 Bearer 前缀，其他头取原值；缺省或空配置不提取），并发送入口 authority；Observer 使用配置的 cluster_name/deployment_environment，分别通过服务和客户查询接口取得归属。两个归属接口支持配置 HTTP/HTTPS POST JSON 调用及 x-remote-data 认证；URI 为空时使用未实现占位。Observer 固定 prd/stg/dev 环境，在有界异步任务中取得 ID 和名称快照；service_name、provider_name、customer_name 经 Doris 直写或 Kafka 链路写入 Doris 独立列及 event_json。占位或失败侧的查询结果为 null，独立计算的密钥摘要仍保留，不回源补写历史；原始 usage 保留，业务 token 不进入事件、数据库或日志。 [归属接口规格](spec/identity-lookup.md)定义 HTTP 对接和名称保存边界。

两个接口均可通过 HTTP 或 HTTPS 发送 POST 请求，请求体使用 JSON，认证头为 x-remote-data。未配置 URI 时，服务取自 Wasm 配置或 Istio 路由（local），客户取自可信认证结果（auth）。无来源时保留 NULL。

Observer 从配置读取部署环境（prd、stg 或 dev），在资源限额内异步查询 ID 和名称。service_name、provider_name、customer_name 在两种投递模式下都会写入 Doris 的独立列和 event_json。

如果某个接口未配置或查询失败，对应的 ID、名称和版本为 null，历史记录不再补写。系统保留原始 usage，业务凭据不会写入事件、数据库或日志。 [归属接口规格](spec/identity-lookup.md)定义 HTTP 对接和名称保存边界。

## 如何关联同一次请求

| 标识 | 来源 | 使用方式 |
| --- | --- | --- |
| `observation_id` | Observer 生成 | 关联事件、去重和统计请求数 |
| `logical_request_id` | Wasm 按 `logical_request_id_headers` 顺序读取 | 关联客户端请求，允许缺失或重复 |
| `x_request_id` | 网关看到的 X-Request-Id | 辅助排查请求 |

候选列表缺省或为空时不采集客户端 ID；最多 8 个头，取首个非空且匹配 `[A-Za-z0-9._:-]{1,128}` 的单值，跳过缺失、非法或重复头，不截断、不补值。配置示例按 `x-client-request-id`、`request_id` 排序。采集插件不再注入 `X-Metering-Request-Id`。Kafka 事件保持唯一的 `schema_version=1` 契约，当前模型直接采用上述字段语义。详情见[采集标识契约](spec/gateway-collection.md#22-请求标识及时间)。

## 构建与本地运行

需要 Go 1.25.0、TinyGo 0.40.1、Python 3.10+、Docker、kind、kubectl、istioctl。插件使用独立模块及仓库内 SDK v0.24.0 扩展副本，依赖由 go.mod/go.sum 锁定。

日常开发执行完整 `make test`，再选择与改动相关的 E2E，无需每次运行全量。已安装 Kubernetes 1.22.17 / Istio 1.13.5 的 kind 环境执行 `make k8s-test`：所选场景需要的 Kafka、Doris、Observer、Consumer、fixture、测试网关及集成测试 Job 在隔离命名空间内运行。下载故障、正文透传 fail-open、批量/rebalance、写入确认丢失、请求 ID、归属和名称缓存场景均由该入口提供。前置条件和断言见[本地 Kubernetes 测试用例](testing-guide.md#kubernetes-端到端测试)。

```sh
make test
python3 scripts/k8s_collection.py test --list-tests
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd'
make manifest
# 删除隔离测试环境及临时数据，保留本地诊断：
make k8s-clean
```

`--test` 可重复指定 Go 顶层用例并运行其全部子用例。`--group deployment`、`--group ecds`、`--group integration` 分别运行部署与扩容、7 类 ECDS 故障恢复、全部 Go 集成用例；多个选择取并集。

只选 Go 用例不运行另外两个专项，不传筛选参数时执行全量。`make k8s-test` 包含构建、Wasm ABI 和 SDK 缓冲区所有权检查，不依赖 `make test`；涉及加载、传输或 fail-open 的改动需选择相应故障场景，汇总逻辑改动另运行 `make summary-test`。

Compose 的 `make local-up` 仅保留手工联调用途，原 `make local-test` 已移除。
产物在 `dist/`：`observer`、`consumer`、`fixture`、`gateway-observer-v1.wasm` 和摘要清单。构建与发布工作流仅在推送 `v*` tag 时触发，普通分支推送与 PR 不触发，也不配置手动启动入口。

CI 运行契约检查、Go 竞态测试、服务构建及固定 TinyGo 镜像构建/ABI 检查；E2E 需在准备好的本地 kind 集群另行执行 `make k8s-test`。

CI 中的 TinyGo 容器使用 Runner 的 UID/GID，并将容器内的 HOME 设置为 `/tmp`，使 Git 能读取同一用户拥有的检出目录，构建缓存和 Wasm 输出也可写。

`collection` 与 Release 工作流采用相同设置；若出现 `error obtaining VCS status: exit status 128`，可先检查容器与挂载仓库的用户身份是否一致。

修复后需推送包含新提交的 `v*` tag 触发构建；重跑旧工作流会继续使用旧提交中的配置。

镜像版本使用 `python3 scripts/image_tag.py` 解析：当前 HEAD 有 Git tag 时取该 tag，无 tag 时取至少 12 位 commit 短 hash；多个 tag 按 Git 版本排序取最高项，历史 tag 不沿用，不兼容 Docker tag 的名称会报错。

README 的服务镜像构建与 `make k8s-test` 使用同一规则；Kubernetes 测试的 topic / 消费组仍通过随机 run-id 隔离。

### 发行包包含哪些内容

`make package` 在本地打包，不访问集群，也不绑定 Pod。可以通过 `PACKAGE_DIR` 指定输出目录。

| 内容 | 默认行为 |
| --- | --- |
| 项目镜像 | 构建 Observer、Consumer、usage-worker 和 Counter Service，保存到 `dist/package/images/images.tar` |
| 依赖镜像 | 仅在传入 `--include-dependency-images` 时归档 Redis、Kafka、Doris 和 Istio proxyv2。否则，目标节点需能拉取或已导入依赖镜像 |
| 部署清单 | 提供单节点 Doris、数据库初始化 Job、采集服务和配套的 ConfigMap、Secret。Kafka 清单位于 `options/kafka/` |
| 网关配置 | 包根目录的 `envoyfilter.yaml` 默认开启采集。可用 `gateway-observer.json` 重新渲染 |
| `manifest.json` | 列出镜像引用、已归档镜像、需另行准备的镜像和网关工作负载选择器 |

省略 `--accepted-request-host` 时匹配所有合法 DNS Host。显式传入参数会覆盖默认名单。目标网关和 Observer 就绪后，按[离线包部署手册](offline-deployment.md)应用配置、重新推送 ECDS 并检查实际采集结果。

**生产部署前请替换开发配置。** 包内采用单节点部署、明文 Kafka 和空密码的 Doris root 账户。生产环境请使用下文的独立基础设施和认证配置。完整打包命令、镜像导入和部署顺序见[分发说明](deployment.md#分发镜像与完整-kubernetes-清单)。

### 本地服务端口

本地栈的已发布端口统一绑定 `0.0.0.0`，可使用服务器 IP 从远端访问：

| 组件 | 宿主机端口 |
| --- | --- |
| 网关 / Envoy admin | 18080 / 19000 |
| Kafka 客户端 | 29092 |
| Doris SQL（MySQL 协议）/ FE HTTP / BE HTTP | 19030 / 18030 / 18040 |
| Observer gRPC / 健康、指标 / Wasm 下载 | 19090 / 19091 / 19093 |
| Consumer 健康、指标 | 19092 |
| 模型 fixture HTTP / 合成 ext_authz gRPC | 18081 / 19002 |

DBeaver 使用 MySQL 驱动连接 `服务器IP:19030`，数据库 `metering_development`、用户 `root`、密码为空。Kafka 的监听地址为 `0.0.0.0`，但 `advertised.listeners` 必须公布客户端可达的实际 IP 或域名；`make local-up` 默认识别服务器 IPv4 地址并保存到已忽略的 `deploy/local/.env`，也可先设置 `KAFKA_EXTERNAL_HOST`。多网卡或 NAT 环境使用客户端实际可达地址：

```sh
KAFKA_EXTERNAL_HOST=192.168.227.128 make local-up
# 持久设置时，在 deploy/local/.env 中配置 KAFKA_EXTERNAL_HOST=服务器IP或域名。
```

Kafka 容器内客户端仍使用 `kafka:9092`。重建容器时 Kafka 日志及 Doris FE/BE 数据由命名卷保留；首次从旧版无持久卷配置启动时，脚本先停栈，将原数据备份到 `.tmp/local-storage-*` 并迁移到卷，再重建容器。已有不匹配的目标卷会使迁移停止，避免覆盖或合并历史。

不要使用 `docker compose down -v` 删除数据卷。

`make local-up` 在 `dist/envoy.remote.json` 渲染实际 Wasm 摘要，重启 Fixture/Observer/Consumer，核对下载内容后重建网关。

网关只挂载配置，插件来自 Observer HTTP 下载。更新本地产物后运行 `make build wasm local-up`，自动回归则使用独立的 `make k8s-test`，不能仅重启旧网关而沿用旧摘要。

脚本只初始化该 Compose 栈，应用 001/002/003 migration，在独立 metering_development 库执行新初始化，并创建 24 分区、72 小时保留、delete 策略的 llm-metering-development topic。

明文 Kafka、合成鉴权、副本数 1 与 Doris root 空密码仅用于开发联调；生产按原方案配置认证、副本、min ISR 和最小权限账号。

普通 JSON / SSE 合成请求：

```sh
curl -N -H 'Host: model.example.invalid' -H 'Authorization: Bearer synthetic-test-key' -H 'Content-Type: application/json' \
  --data '{"model":"fixture","stream":true,"messages":[{"role":"user","content":"synthetic fixture"}]}' \
  http://127.0.0.1:18080/v1/chat/completions
curl http://127.0.0.1:19091/metrics
curl http://127.0.0.1:19092/readyz
```

fixture 只模拟 ext_authz 访问允许与模型 usage，不实现真实密钥鉴权或模型调用。集成测试写入合成事件及隔离的未知版本测试 topic/group；这些诊断事实保留在本地库，测试不会清理已有业务数据。

all-in-one Doris 的 BE 注册地址是回环地址，因此本地 Consumer 直连 `doris:8040`；生产 FE→BE 重定向返回的全部目标需从 Consumer 所在网络可达。

### 本地请求及入库检查

手动发送合成请求、检查服务并查询入库结果：

```sh
curl -N -H 'Host: model.example.invalid' -H 'Authorization: Bearer synthetic-test-key' -H 'Content-Type: application/json' \
  --data '{"model":"fixture","stream":true,"messages":[{"role":"user","content":"synthetic fixture"}]}' \
  http://127.0.0.1:18080/v1/chat/completions
curl --fail http://127.0.0.1:19091/readyz
curl --fail http://127.0.0.1:19092/readyz
curl --fail http://127.0.0.1:19091/metrics
curl --fail http://127.0.0.1:19092/metrics

# Consumer 默认最多等待 15 秒攒批，查询时允许相应写入延迟。
docker compose -f deploy/local/compose.yaml exec -T doris \
  mysql -uroot -h127.0.0.1 -P9030 -e \
  'SELECT event_type, usage_status, input_tokens, output_tokens FROM metering_development.events_raw ORDER BY ingested_at DESC LIMIT 10;'
```

DBeaver 使用 MySQL 驱动连接 `服务器IP:19030`，数据库 `metering_development`、用户 `root`、密码为空。明文 Kafka、空密码和单副本只适用于此隔离联调环境。

```sh
# 查看状态和日志
docker compose -f deploy/local/compose.yaml ps
docker compose -f deploy/local/compose.yaml logs --tail=100 observer consumer gateway

# 修改代码后重新构建；local-up 重算下载摘要并重启相关进程
make build wasm local-up
make test
# 按当前改动选择相关 E2E，此处以普通 JSON / SSE 采集为例
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd'

# 停止全部联调组件，保留数据
python3 scripts/local_collection.py stop
```

Kafka、Doris 数据保存在命名卷中；不要用 `down -v` 清理需要保留的数据。启动脚本会在迁移旧容器数据时先备份到 `.tmp/local-storage-*`。服务配置修改后需要重启进程。

## 归属 API 配置与名称查询

Observer 环境仅接受 `prd`、`stg`、`dev`。分别设置 `observer.service_lookup.uri` 和 `observer.customer_lookup.uri` 为完整 HTTP/HTTPS 端点；每项通过 `credential_env` 指定提供 `x-remote-data` 值的环境变量，默认示例分别为 `METERING_SERVICE_LOOKUP_TOKEN`、`METERING_CUSTOMER_LOOKUP_TOKEN`。

URI 为空时不要求查询凭据，改用本地服务身份或认证客户身份；非空但凭据缺失时启动报固定配置错误。HTTPS 私有 CA 可通过各项 `ca_file` 指定挂载文件，证书验证始终启用。Kubernetes 模板可从可选 Secret `llm-token-stats-observer-lookups` 注入同名环境变量，Compose 从启动环境传入，均不提交真实凭据。

`credential_env` 只能填写环境变量名，不能直接填写密钥。服务查询应设置 `"credential_env": "METERING_SERVICE_LOOKUP_TOKEN"`，将真实密钥放入 `llm-token-stats-observer-lookups` Secret 的 `METERING_SERVICE_LOOKUP_TOKEN` 键；Observer StatefulSet 已通过 `envFrom` 注入该 Secret。

客户查询同理使用 `METERING_CUSTOMER_LOOKUP_TOKEN`，其 URI 为空时无需提供该密钥。变量名为空或格式非法会触发 `config_lookup`；变量名合法但对应凭据缺失或不适合请求头时会触发 `lookup_credential`。

更新 ConfigMap 和 Secret 后重启 Observer；离线包的操作命令见包内 README。

两个接口的 HTTP 200 响应使用 `responseCode`、`responseMsg`、`success`、`data` 包装。成功要求 `responseCode="000000"`、`success=true`，原有 ID 与名称位于 `data`。

未查询到数据或查询出多条数据使用 HTTP 200、`responseCode="650013"`，统一映射为 `lookup_invalid_response`，不能推断为未登记；第三方入参检查不合法使用 HTTP 200、`responseCode="100001"`，映射为 `lookup_unavailable`。

两者 `success=false`，`data` 为 null 或缺省。认证失败使用 HTTP 401、`responseCode="401"`、`success=false`、`responseMsg="Unauthorized"`，映射为 `lookup_unavailable`，合法认证响应的消息同样记录脱敏日志。

HTTP 400、429、5xx 保持原故障处理，不兼容旧英文业务码。不接受旧扁平成功响应，详细映射见[归属接口契约](spec/identity-lookup.md#48-错误契约与-observer-映射)。

每次实际 HTTP 查询完成后，Observer 按统一文本格式记录 `event=identity_lookup_response`，包含查询类型、耗时、HTTP 状态、业务码、成功标志、脱敏后的 `responseMsg` 和本地状态；成功为 INFO，失败为 ERROR，并遵循 `LOG_LEVEL` 和同类故障汇总规则。

消息不参与判断，可省略或为空；先替换当前凭据及客户 token，再按 UTF-8 边界限制为 1024 字节，转义换行和控制字符。不打印 URL、请求体、认证头、data 或非法响应的原始正文。响应包装不进入 Kafka/Doris。

日志使用进程共享的 256 条有界队列和单个输出协程；只有已脱敏文本入队，阻塞不影响归属返回、token 清理和额度释放。队列满时丢弃新日志，保留 `metering_lookup_logs_dropped_total`，并提供进程级 `metering_logs_dropped_total`；退出排空最多等待 200ms。

`lookup_timeout_ms` 默认 200 ms（最大 2000），两类查询并行使用请求级等待截止时间，从查询协调开始时计时；共享任务沿用首次发起时的截止时间，加入者不延长；`lookup_max_concurrency` 默认 64（最大 256），不排队；每项 `max_requests_per_second` 默认 1000，独立限速且不等待。

缓存命中和合并等待先于远端额度检查，不占远端并发或速率额度；只有发起新任务的请求占用并发额度。响应正文和响应头各限 8192 字节，不跟随重定向、不使用环境代理、不自动重试、不缓存原始 token。

进度 ACK 和正文处理不等待外部查询；两类事件在相同快照冻结后发送。

每项 `service_lookup.cache` / `customer_lookup.cache` 默认启用实例内 LRU 成功缓存：`max_entries=10000`、`ttl_seconds=1800`、`stale_if_error_seconds=900`、`stale_retry_interval_seconds=5`。

两个接口独立配置；省略字段用默认值，`enabled=false` 关闭该接口缓存及查询合并，宽限期设为 0 关闭旧值回退。容量范围 1–100000，TTL 1–86400 秒，宽限期 0–86400 秒，重查间隔 1–300 秒。

部署、离线打包配置沿用相同默认值；修改配置后重启 Observer，实例重启会清空缓存。

服务键包含规范 Host、固定集群和环境；客户键是使用进程随机密钥生成的 API Key HMAC-SHA256，不保存原始 token。相同键的并发未命中共享一次查询，加入者立即清理自身 token。

TTL 到期等待刷新；仅网络故障、超时、HTTP 5xx、契约有效的 429 或本地额度不足，可在额外 15 分钟内沿用旧值并保持 `mapped`。失败后同条目 5 秒内不重查，到期由下一次观察触发刷新；没有定时后台刷新。

HTTP 401/403、100001、650013、非法响应及其他明确错误立即清除旧值。命中或失败不延长寿命，默认最多沿用至成功查询后的 45 分钟；名称与归属变化因此可能延迟反映，历史数据保持原快照。

详细规则见[归属结果缓存](spec/identity-lookup.md#410-归属结果缓存)。

缓存命中不重复记录 responseMsg；实际刷新失败仍记录实际调用结果。缓存指标以 `metering_lookup_cache_service_` / `metering_lookup_cache_customer_` 为前缀，提供 `hits_total`、`misses_total`、`shared_waits_total`、`stale_used_total`、`refresh_failures_total`、`evictions_total` 和 `entries`，不含 Host 或密钥摘要。

HTTP 401/403 在响应头确认后立即登记不可回退的 `lookup_unavailable`，撤销旧条目及同键未冻结的缓存候选；401 的正文仅用于诊断，缓慢、不完整或超时的正文不能使事件回退为旧归属的 `mapped`。

原 worker 仍在原查询预算及 8192 字节上限内读取 401 正文，完整有效的 `responseMsg` 继续脱敏入队；不增加后台读取任务，查询额度与 token 仍在 worker 实际退出后释放。同次查询只统计一次失败，已冻结事件保持原快照。

HTTP 客户端总超时为 2 秒，拨号（含 DNS 解析）和 TLS 握手各有独立的 2 秒超时。查询截止后，尚在建立的连接仍受阶段超时约束，故障连接最终关闭并释放每主机连接额度；阶段超时归类为 `lookup_timeout`。

HTTP 不读取 `ca_file`，传输保护由部署链路提供；HTTPS 使用镜像自带的系统根证书及可选附加 CA，持续校验证书和主机名，不自动降级为 HTTP。观察取消、超时或 ACK 失败时，已接纳查询继续到完成或原截止时间，保留查询成功时返回的 ID 和名称，尚未返回结果的接口按缓存规则复核旧值，无法回退时标为 `lookup_timeout`。事件仅定稿一次，保留已校验的 End；迟到结果不改写快照。

查询额度直到底层任务真正退出才释放，客户查询返回后清理 token。该行为不改变业务转发和事件投递边界，也不保证进程退出时查询完成。

名称从接口返回值保存到 Kafka 必填键及 Doris `service_name`、`provider_name`、`customer_name` 可空列，单项非空 UTF-8、最多 512 字节。

`requests`、`request_statistics`、`event_details` 和 `usage_effective` 可直接查询名称；同一请求名称不一致按冲突隔离。

小时、日、月汇总同时按客户、服务、供应商的 ID 和名称分组。同名不同 ID、同 ID 不同名称分别统计。

```sql
SELECT observation_id, service_id, service_name,
       provider_id, provider_name, customer_id, customer_name
FROM metering_development.requests
WHERE observation_id = '<observation_id>' AND has_conflict = 0;
```

新库初始化直接包含名称列及最终视图；名称作为请求快照保存，并带入小时、日、月汇总。迁移不再提供补列、重建旧视图或补注释脚本，本地入口要求已有库与当前模型一致，否则应选择隔离空库重新初始化。工具不会自动删除旧开发数据。

## 协议生成与版本

Protobuf 工具：protoc 29.3、protoc-gen-go v1.36.5、protoc-gen-go-grpc v1.5.1。生成文件保存标准工具版本标记；运行时 protobuf v1.36.10、gRPC-Go v1.78.0、franz-go v1.18.1，最终版本以 go.mod/go.sum 为准。

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
# 把以上工具目录加入 PATH，安装 protoc 29.3 后：
make generate
```

`observation.proto` 的 go_package 已固定到本项目。Wasm 使用有界手工编码与标准 Protobuf 互操作测试，禁止将 gRPC-Go 编入插件。

基底 SDK 导出 ABI marker `proxy_abi_version_0_2_0`，实际正文回调名为 `proxy_on_request_body`；ABI 脚本检查这些真实符号、gRPC 回调/hostcall 及无 socket imports，保留基底 marker。

## Wasm Host 白名单

仅在 Wasm 配置顶层维护 `accepted_request_hosts`。支持精确 DNS 域名、`*.example.com` 和 `*`；后缀通配匹配任意层级子域名，不含根域名。

请求从 `:authority` 规范化，先拒绝非 ASCII 字符，再转小写并去端口和末尾点，不读取转发头。规则最多 1024 项，且整体 Wasm 配置仍须满足 64 KiB 上限；加载时转小写、去末尾点；端口、URL、IP、其他通配符和规范化后重复项均为无效配置。缺省或空名单不采集；非法配置停用插件采集，继续放行业务。

`make package` 和 Release 发布脚本会在省略 Host 参数时显式写入 `["*"]`；生成的配置因此匹配全部合法 DNS Host。直接提供给 Wasm 的配置仍按上述缺省、空名单规则处理。

Host 无效或不匹配时，在提取凭据、建立观察流、处理响应之前直接透传，分别记录 `metering_requests_ignored_invalid_host_total`、`metering_requests_ignored_host_total`，无域名标签。

Observer / Consumer 不维护服务或 Host 白名单，仍校验配置版本、协议和字段状态一致性；历史空 Host 诊断事件仍按原事件契约处理。

升级时请按以下顺序操作。

1. 构建新 Wasm，用新摘要渲染 EnvoyFilter，确认其中包含 Host 名单后启用。
2. 更新 Observer 和 Consumer 二进制文件，从两者的配置中删除旧名单。它们不再接受 `accepted_service_ids` 或 `accepted_request_hosts`。
3. 重新生成已有离线包。生产环境仍需单独验收。

## 网关响应采集

默认不读取请求正文。开启 `request_body_capture_enabled` 仅旁路发送原正文，采集本身直接 Continue。仅显式开启 `inject_stream_usage_enabled` 时，Wasm 可为流式聊天请求暂缓转发、解析并补入缺失的 `stream_options.include_usage: true`，保留客户端显式值。正文上限 512 KiB，Pod 独立缓冲预算 128 MiB，首片起最多等待 500 ms。超限、超时或失败时放行原正文。

模型服务负责返回 usage；缺失时保存 null/unknown，request_model 由 Observer 从已采集正文提取，仅写请求事件，关闭或未知为 null。

响应按最多 16 KiB 分片旁路发送，保留原回调时间；SSE/usage/TTFT/TPOT 解析均在 Observer。

每个 Worker 默认 4 条长期 gRPC 流复用独立观察；批次最多 32 KiB、128 帧或等待 10 ms，采用累计批次 ACK。单个观察的关闭不关闭共享传输；ACK 超过 2 秒、传输故障或 Pod 级额度不足时放弃受影响观察并放行业务。

观察时长默认 30 分钟、最大 1 小时；Observer 内部固定 1 小时＋5 秒兜底。

SharedData CAS 分块额度覆盖 Pod 中同 vm_id 的所有 Worker：默认 131072 个观察、256 MiB 待发及未确认载荷、524288 条记录。

vm_id 必须稳定且该 Pod 只能安装一个采集实例；不能按 Worker 或发布代数重复配置额度。额度配置不同会停用新实例采集，调整额度须重启 Pod。详细协议、配置和 RSS 验收边界见[实现方案](spec/gateway-collection.md)。

本次直接替换 Wasm–Observer 内部协议，不兼容旧逐请求传输端点；两端必须配套更新。请求事件可包含输入 estimated；响应事件格式及统计口径不变，升级期间仍须验证业务透传。

Observer 默认允许 1048576 个观察，parser_budget_bytes 为 10 GiB（实际保留内存按需计账），可配置至 64 GiB；生产应按实际响应并发配置资源和实例数。

## 服务配置与部署

入口为 `observer --config PATH`、`consumer --config PATH`。服务配置严格拒绝未知字段；Observer/Consumer 分别读取自己接受的 config_version 和 service 注册。

本次采用唯一新契约并初始化隔离库；正常同契约重放仍需保留对应 config/service 注册，禁止混入旧格式消息。

部署模板在 [Observer](../deploy/observer/observer.yaml)、[Consumer](../deploy/consumer/consumer.yaml)、[EnvoyFilter](../deploy/gateway/envoyfilter.yaml)。

先 `make wasm`，再构建 Observer/Consumer Dockerfile 镜像，替换 image digest，建立 metering namespace、对应 ConfigMap/Secret，再使用模板。

生产配置示例在 `configs/*.production.example.json`，其中地址是待核对的样例，不代表已部署。Kafka 支持挂载 CA/客户端证书与 SASL PLAIN 环境变量；`kafka.topic` 支持合法 Kafka 名称，Observer 与 Consumer 必须配置一致，生产约定使用 `llm-metering-events`，隔离测试使用专属 topic。

Doris DSN、HTTP 用户及密码从 Secret 环境变量读取。DSN 必须显式配置连接和读写超时；服务将 SQL 会话及 Go Location 固定为 Asia/Shanghai，覆盖 DSN 中其他时区设置；禁止将密码写入配置或提交仓库。

需要受控网络与网格 mTLS，模板没有代替真实认证、网络策略或 G0 验收。

EnvoyFilter 模板不可原样 apply；必须校验渲染后的 JSON。按命名空间和已有工作负载标签渲染，默认关闭：

```sh
python3 scripts/render_gateway_filter.py \
  --gateway-label istio=ingressgateway \
  --gateway-namespace istio-system \
  --wasm-file dist/gateway-observer-v1.wasm \
  --wasm-url http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm \
  --wasm-cluster 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local' \
  --output dist/envoyfilter.disabled.yaml
# G0/G1 通过后，为该工作负载使用显式 --enable。
```

`gateway_instance_id` 由 Wasm 在插件启动时读取 Envoy 的 `node.metadata.NAMESPACE` 和 `node.metadata.NAME`，组合为 `namespace/pod-name`；配置 JSON 不再接受此字段。

Istio 1.13.5 默认提供这两项元数据，身份读取无需额外修改 Pod 模板；ECDS 下载转换开关仍须按下文设置。多个副本共享同一 EnvoyFilter，各自读取实例名称，扩容或重建后无需重新渲染。

标识不包含 Pod UID，同名 Pod 重建后标识不变；跨集群分析需结合 `cluster_name`。命名空间按 DNS label 校验（最多 63 字节），Pod 名称按 Kubernetes DNS subdomain 校验（总长最多 253 字节，不另限每段 63 字节）；身份缺失、非法或组合后超过现有协议的 128 字节上限时停止该插件采集，增加 `metering_gateway_identity_unavailable_total`，业务继续放行；不截断名称、不回退到固定值，也不读取客户端请求头。

独立渲染默认通过代理 `metadata.NAMESPACE` 与工作负载启动标签共同匹配，以便将根配置命名空间中的资源限制在目标命名空间。`make package` 生成的 EnvoyFilter 按工作负载标签匹配，位于根配置命名空间时也会匹配其他命名空间的同标签网关。

资源默认名称为 `llm-token-stats-envoyfilter-wasm`，不自动追加摘要；同一命名空间多网关需要独立配置时，渲染和打包须通过 `--envoyfilter-name` 显式指定不同名称。

自定义名称必须以 `llm-token-stats-` 开头且为不超过 63 字符的 DNS 标签；启用态和关闭态名称相同，选择器变更会更新同名对象。默认 `istio-system`、`istio=ingressgateway`，通过 `--gateway-label` 可替换默认标签。

Wasm 使用远程 URL、HTTP 集群和实际文件 SHA-256 加载；模板插在 router 前，要求 ext_authz 已在它之前，以真实 config_dump 核验。

每 Worker 一份 Root；生产热更新及回退仍需完成灰度验收。从旧版迁移先移除按 UID 命名或固定名 `gateway-observer` 的过滤器，避免新旧重复安装。

Istio 的 `outbound|端口|子集|服务DNS` 是路由集群名，不能原样作为 Go gRPC 服务的 HTTP/2 `:authority`。插件保持 `cluster_name` 不变，自动将这类集群的 authority 设置为 `服务DNS:端口`；普通本地集群名保持原值，不改变集群 TLS/SNI。

自定义 ext_authz 若同样使用 Istio 集群名，必须在其 `grpc_service.envoy_grpc.authority` 显式填写有效服务 DNS。

Doris SQL 查询和 HTTP Stream Load 统一使用 `dsn_env` 指向的 DSN 中的用户名和密码，凭据在初始化时读取，更新 Secret 后需重建 Pod。

Doris 配置已移除 `allowed_load_hosts`、`username_env`、`password_env`，更新配置时需删除这些字段，独立的 `DORIS_USER`、`DORIS_PASSWORD` 不再生效。

`fe_url` 指定首次 Stream Load 请求的入口，生产环境可填写固定 ELB 地址。Consumer 初始化时校验该入口是带主机名且无内嵌凭据的 HTTP(S) URL。

Consumer 信任每一跳返回的 `Location`，307/308 可以跨主机、跨端口跳转，每个目标都会收到相同的 DSN 凭据、完整批次正文、label 和导入参数。

目标 URL 中的用户信息会被移除，认证统一使用初始化时读取的 DSN 凭据。301/302/303 沿用 Go HTTP 客户端的默认行为，下一跳使用 GET 并省略正文。

跳转规则只产生 `level=WARN event=doris_redirect_warning`，Consumer 随后继续交由 HTTP 客户端处理。告警原因包括目标带用户信息、超过三跳、HTTPS 降级、方法改变、协议或主机名异常。

日志记录原因、跳数、状态码、下一跳方法及两端的协议和主机端口，省略用户信息、路径、查询参数和片段。重复告警首条详细记录，后续定期汇总。跳转链共用 HTTP 客户端 60 秒总超时和调用方截止时间，循环跳转随请求超时结束。

HTTP 传输错误和 Doris 导入失败按实际结果处理，Kafka offset 在数据可见性核验成功后提交。Consumer 所在网络须能访问所有目标，ELB 返回的 BE 地址及端口同样需要可达。

每个 label 的冻结内容摘要参与命名，超时或确认丢失后先查询原事务为 VISIBLE，再核对全部行键，通过后提交 Kafka offset。`Label Already Exists` 需要经过相同的可见性和行键核验。

## Observer Wasm 下载服务

Observer 镜像复制 `make wasm` 的 `dist/gateway-observer-v1.wasm` 到 `/usr/share/metering/wasm/gateway-observer-v1.wasm`；`.dockerignore` 仅放行这一产物。

打包、摘要渲染与发布清单应使用同一份文件，避免重新编译后继续使用旧摘要。默认生产配置如下：

```json
"wasm_download": {
  "listen": ":9093",
  "file": "/usr/share/metering/wasm/gateway-observer-v1.wasm"
}
```

字段位于 `observer` 中。省略该对象即关闭服务；启用后 `file` 必填，`listen` 缺省为 `:9093`，文件不可读、文件头非法或端口绑定失败会阻止启动。服务启动时打开固定文件，只有重启才切换产物。

仅接受 `GET/HEAD /wasm/gateway-observer-v1.wasm`，返回 `application/wasm`、文件 SHA-256 ETag 与 `Cache-Control: no-store`；其他路径为 404、其他方法为 405。

最多 8 个并发下载，超限 503；读头超时 3 秒、写超时 30 秒。处理下载不等待 Kafka，也不经过 gRPC 解析预算；指标为 `metering_wasm_download_requests_total`、`metering_wasm_download_busy_total`，没有动态标签。

```sh
# 本地联调；生产可另开终端执行 kubectl -n metering port-forward service/llm-token-stats-observer 19093:9093
curl --noproxy '*' --fail --output dist/gateway-observer.download.wasm \
  http://127.0.0.1:19093/wasm/gateway-observer-v1.wasm
sha256sum dist/gateway-observer-v1.wasm dist/gateway-observer.download.wasm
```

网关通过 ECDS 使用原生 `code.remote` 加载，下载超时 5 秒、额外重试 0 次，设置 `fail_open: true` 和 `nack_on_code_cache_miss: true`。

HTTP 过滤器配置 Lua 透传默认值及 `apply_default_config_without_warming: true`，首次下载不会阻塞监听器；后续 ECDS 更新被拒绝则保留上一份有效配置。关闭态直接安装 Lua，不依赖 Wasm。

当前隔离验收网关固定为 `istio/proxyv2:1.13.5`（Envoy 1.21.3-dev）。1.13.x 已复现宿主崩溃，关闭态 Lua 适用于旧代理。独立渲染的启用补丁默认以 `proxyVersion` 排除 1.13.x。包内启用清单省略版本和代理命名空间匹配。

应用前须确认所有匹配工作负载的网关均使用兼容 ECDS 的代理版本，应用后按[离线部署说明](offline-deployment.md)重推并验证采集。本地控制面仍为 1.13.5，仅用于隔离兼容性评估。

生产应选择受支持的完整 Istio 版本组合并完成 G0–G5。

目标网关需设置 `ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false` 并完成滚动，否则 Istio 1.13.5 默认由 Agent 下载并重写为本地文件，不能据 YAML 中的 outbound 集群推断实际下载路径。

开关影响同一网关上的所有 ECDS 远程 Wasm，须核对其他插件。为使重推命令能确认加载，在 Pod 的 `proxy.istio.io/config` 中将 `.*extension_config_discovery.*` 合并到 `proxyStatsMatcher.inclusionRegexps`，保留既有设置并完成滚动；旧版默认统计匹配规则不导出这些指标。

下载集群默认是 `outbound|9093||llm-token-stats-observer.metering.svc.cluster.local`，保留网格 mTLS；采集 gRPC 仍使用 9090 的 HTTP/2 集群。

下载端口默认 ClusterIP，Observer 本身不终止 TLS、不提供下载鉴权。

ECDS 内部名称按配置摘要隔离；Kubernetes EnvoyFilter 名称仍固定。重推时原子更新 EXTENSION_CONFIG 和 HTTP_FILTER 的订阅名称，保留 Wasm 参数与 VM 初始化配置，避免反复复用旧监听器上下文。

固定旧版 Envoy 存在 [ECDS 上下文生命周期问题](https://github.com/envoyproxy/envoy/issues/14930#issuecomment-1240343729)，本地曾复现，不能仅凭 fail_open 或缓存开关认定更新安全；本次回归要求无意外重启。

首次缓存缺失会 NACK 并后台下载。旧版控制面不因 NACK 自动重推；首次安装、下载恢复、网关重启或扩容后在源码仓库中运行 `python3 scripts/reload_gateway_filter.py --context CONTEXT --gateway-namespace NAMESPACE --envoyfilter-name NAME`。

命令默认等待 120 秒，每 15 秒重试，无需重启 Pod。使用目标 ECDS 加载计数及配置/身份错误增量确认加载；实际激活仍需用 SSE 响应采集与 Kafka/Doris 事件验证，普通 `config_dump` 中的订阅或业务 200 都不足以证明采集已工作。

清单使用块式 YAML，插件参数通过 `Struct` YAML 映射传入；旧版 Envoy 将 Struct 作为 Protobuf 二进制传递，新 Wasm 已支持该格式；既有独立 JSON 输入继续支持。

新 Wasm 支持有界 Protobuf Struct 和严格 JSON，并复用字段、Host、身份与预算校验；解析失败只禁用采集，保持业务透传。Struct 解码无反射并有深度/节点界限，拒绝重复键、非法 UTF-8、非整数/非有限数，维持 64 KiB 上限及 `schema_version=1`。

VM 内不使用依赖 panic/recover 的 YAML 解析器。TinyGo 构建固定 `-buildmode=wasi-legacy`，避免命令式 WASI 入口调用 `proc_exit`；ABI 检查同时拒绝套接字、文件系统和进程退出导入。

仅保留当前镜像的单个文件。先更新所有 Observer 副本并核对摘要，再更新匹配的新清单并重推；滚动期间允许缺少采集。回退先恢复对应 Observer 镜像，再恢复匹配清单。停采使用关闭清单或删除过滤器。ECDS 兜底不覆盖 Envoy/节点崩溃或 OOM 等宿主故障。

## Consumer 恢复与统计边界

每分区顺序执行：冻结记录 → events_raw / ingest_rejections 可见 → 跨在线分区冲突标记可见 → 全部日期通知可见 → 批次凭据可见 → 提交下一 offset。

数据库出现故障时，Consumer 暂停消费对应分区，保留当前批次并在限定范围内重试。分区移交后，原 Consumer 停止发起新的写入和提交，接管方从已提交的位置重放。

如果事件 ID 和内容摘要都相同，Doris 通过 Unique Key 去重。如果同一个事件 ID 对应不同内容，系统保留各个版本，并长期保存冲突标记。

Consumer 按 Kafka 分区跨多次拉取攒批：达到 `max_batch_rows`（默认 5000，可配置范围 1–20000）、`max_batch_bytes`（默认 4 MiB，可配置范围 32768–16777216 字节，即最多 16 MiB），或最早一条记录等待 `flush_interval_ms`（默认 15000 ms，即 15 秒；可配置范围 1–600000 ms，最多 10 分钟）后写入；下一条放不进字节预算时先写已有前缀。

字节预算按 Kafka key/value 计量，不是展开后的 Stream Load 正文或进程 RSS 上限。每次拉取最多配置的行数，没有额外的 128 条写入限制；数据库回查仍按 128 条拆分查询，提取组内共同键条件减少重复表达式；不同记录的多列键保持配对匹配，不放宽可见性校验。

每个已分配分区保留一份未满批次或一份失败后的冻结批次，写库并发最多 4 个分区；处理轮次到期时最多额外保留一份 poll 结果及其合并的已有缓冲，处理完之前不继续拉取。

总内存还包含冻结对象、展开后的编码正文与 Kafka 客户端缓冲，需要按分区数和实际事件大小验收。例如 24 个分区各缓存接近 16 MiB 时，仅记录字节就接近 384 MiB，不能据此推断 512 MiB 的进程内存限制足够。

辅助数据减少小批导入：初始化起点和缺口先按持久键查询，已登记事实不重复导入；同一次失败重试沿用冻结正文、审计时间及 label。初始化和巡检失败按 5、10、20、40、60 秒退避，之后最多每 60 秒重试，成功清零；普通消费批次仍沿用原有重试策略。

巡检正常周期仍为 1 分钟，各实例独立执行。冲突标记仅补缺失 ID，REPAIR 通知按单个观察、日期和证据摘要稳定标识，证据未变则跳过，新增证据或日期仍补通知；标记和通知分别核对，进程中断后不会因标记已存在而漏补通知。旧版按查询分组生成的 REPAIR 通知可能在首次巡检时补出新的稳定通知。

查询仍每 128 个 ID 分组，写入按表合并，每表缓冲最多 5000 行或 1 MiB 编码正文，先确认冲突标记，再确认通知；失败批次保留到后续巡检重试。两表缓冲、对象及查询结果另占内存。数据未变化时巡检不产生导入，但全表冲突查询及各分区水位查询仍执行；本次优化不等于消除查询压力。

每个分区从本批第一条消息开始计时。即使之后没有新消息，时间一到也会写入。新消息不会重置计时，其他分区到期也不会触发本分区提前写入。

等待批次凑齐不影响 Kafka 拉取和分区移交。`fetch` 最长等待 5 秒，应用每次 `poll` 最长等待 500 ms。

每轮处理保护预算为 330 秒、单批冻结/写库/提交预算为 300 秒，单批仍受本轮剩余时间限制；Kafka 再均衡超时为 360 秒，为处理结束和分区移交留出余量。预算到期取消处理并释放保护，未开始的记录下轮继续；单次拉取仍沿用 4 MiB、每分区 1 MiB、响应读取 8 MiB 的限制，通过跨 poll 累积实现 16 MiB 批次。

分区重新分配时，Consumer 按分区是否移交分别处理。

- **保留的分区**继续使用原有缓冲和写入截止时间。
- **移交的分区**清除未提交的缓冲和已确定的批次。接管方从 Kafka 已提交的位置重放。移交时不强制写出小批次，进程退出时也不等待批次到期。

失败重试沿用冻结内容及 label，确认全部可见后才提交 offset。初次审计及分钟巡检不等待缓冲清空；旧分配的审计结果不能更新新分配的就绪状态。

三个字段省略或为 0 时使用既有默认值；负数、越界值和小于 32768 的非零字节预算拒绝启动。以下片段同时启用三个新上限，须合并到现有 Consumer 配置的 `consumer` 节点中：

```json
{
  "flush_interval_ms": 600000,
  "max_batch_rows": 20000,
  "max_batch_bytes": 16777216
}
```

单批 300 秒执行预算从冻结编码开始计算，多表导入、冲突查询、事务可见性和行键核验、Kafka offset 提交共用；攒批等待单独计算。每次 Stream Load 的服务端超时为 30 秒、HTTP 客户端总超时为 60 秒，HTTP 超时包含连接、允许的重定向及响应读取。

DSN 模板使用 MySQL 建连 10 秒、读取 30 秒、写入 10 秒；已有部署需自行更新 `DORIS_DSN` 并重建 Consumer Pod，单独修改 DSN 不会改变 HTTP 或 Stream Load 超时。

成功后立即继续，不会等待预算耗尽；慢库或故障期间会更久占用处理槽位，并可能延后其他分区处理、巡检及分区移交。进程退出会取消在途操作，不等待 300 秒预算结束。

600000 ms 是最大攒批等待预算，不是每隔 10 分钟才允许写库：条数/字节达到上限会提前写入；实际可见延迟还包括冻结、排队、数据库处理和重试。攒批时尚未发起 Doris 导入，不自动放宽 Doris HTTP/事务超时。

提高上限不会自动修改默认参数或部署资源；启用大批次前需按实际分区数验收内存及处理耗时。

20000 条、16 MiB 和历史十分钟到期写入的隔离 Kubernetes 验收结果见[大批次验收记录](verification/consumer-batch-limits-verification.md)。

当前空闲到期集成用例使用真实 1 分钟等待，持续检查不得提前写入，并验证到期后的数据可见性与 offset 提交；600000 ms 上限仍由配置与调度单元测试覆盖。

[消费协调初始化](../migrations/doris/metering/002_consumer_coordination.sql)保存消费起点和保留期缺口；这些表及凭据/通知本轮不自动清理。

新组持久登记 Kafka earliest；已有组缺少起点时通过 `initial_offsets` 明确接管。多份不兼容起点阻塞分区。已保存的恢复位置落后于 earliest 时登记缺口并暂停；经人工处置后，`gap_resume_offsets` 必须填写该分区当时的 earliest，不能填 latest。恢复新流量不会抹掉缺口或把历史覆盖改为可信。

未知正整数 schema_version 暂停分区且不提交；格式错误及永久非法消息只保存坐标、摘要和固定原因，不持久化原始非法正文。每分钟巡检永久冲突与连续水位：由持久起点、区间凭据和 Kafka committed offset 推导，不使用 MAX(offset) 跨越空洞。

存在缺口、缺凭据或巡检失败会使 Consumer `/readyz` 为 503。单次证据/凭据扫描有 100000 行保护，达限即停止确认并计数；生产扩展需验证巡检容量。

统计/查询 HTTP API 尚未实现。usage-worker 每小时刷新当天的小时统计，每日根据日期通知刷新日、月统计并修正历史小时数据；成功状态说明对应日期的已观察数据完成计算，不代表 Kafka 已消费到最新或不存在历史缺口。

需同时核对消费凭据、offset 和 consumer_partition_gaps，不能把 Consumer 健康探针当作完整性证明。运行及回填见[Doris 调度与恢复](doris-summary-coordination.md)。

固定指标不携带 UUID、身份或正文标签。Wasm 暴露选择/忽略、取消原因与 active_streams/inflight_bytes/inflight_messages；Observer 暴露 active_observations/parser_reserved_bytes、定稿与发送结果；Consumer 暴露 batch_committed/batch_failure、partition_paused、audit/watermark 状态。

服务均有 `/livez`、`/readyz`、`/metrics`。资源预算是记账上限，尚需加上 Go/VM heap、HTTP2/native buffer 及存活代数，不能等同于 RSS 承诺。

## 验证记录与未完成门槛

本地使用公开 `istio/proxyv2:1.13.5` 中的 Envoy，静态配置运行并通过 Observer 下载 Wasm，过滤器顺序为 ext_authz → Wasm → router；Kafka 3.9.2、Doris 4.1.3。这验证固定 Envoy hostcall 和数据链路。2026-10-15 另已在本地 kind Kubernetes 1.22.17 / Istio 1.13.5 控制面完成独立命名空间部署、XDS 匹配、强制 mTLS 下载及 gRPC 采集入库验证，见[验证记录](verification/gateway-collection-verification.md)和[Kubernetes 测试说明](testing-guide.md#kubernetes-端到端测试)；私有镜像、真实 Auth、生产容量和完整 G0–G5 仍未验收。

2026-10-15 另已在本地 kind Kubernetes 1.22.17 / Istio 1.13.5 控制面完成独立命名空间部署、XDS 匹配、强制 mTLS 下载及 gRPC 采集入库验证，见[验证记录](verification/gateway-collection-verification.md)和[Kubernetes 测试说明](testing-guide.md#kubernetes-端到端测试)；私有镜像、真实 Auth、生产容量和完整 G0–G5 仍未验收。

2026-10-14 已将所有本地发布端口切换到 `0.0.0.0`，通过服务器 IPv4 地址验证全部 11 个 TCP 端口、健康检查、Doris SQL 和 Kafka 元数据连接。

切换前的 108 条原始事件、129 条消费凭据及 24 个 Kafka 分区的消费位置、日志末尾位置均保持一致；数据备份保留在 `.tmp/local-storage-*`。

重新执行 `make test build wasm` 与禁用缓存的 `make local-test` 均通过，集成测试实际写入和查询 Doris；再次调用存储迁移检查不会重建已有挂载卷的容器。

已通过契约/文档/表字段一致性检查、Python 测试（含本地地址配置、迁移覆盖保护和备份失败恢复）、Go 单元和竞态测试、SDK internal/proxytest 测试、TinyGo 编译与 ABI 检查。

事件规范编码与摘要同仓库 golden 对照；标准/手工 Protobuf 互操作、非法帧、逐字节 JSON/SSE 分片、usage 候选冲突、提交屏障故障及撤销 owner 由自动测试覆盖。

真实本地集成覆盖普通 JSON、SSE/响应 trailers、Start ACK 关联、unknown 保留 NULL、非白名单请求、相同事件重放去重、不同变体冲突隔离、日期通知/凭据、未知版本暂停；HTTP1 chunked 中途停顿超过 500 ms、256 KiB 边界/边界加一/1 MiB 请求的上游正文摘要保持原样，超时观察降为 partial/unknown，正常延迟响应可通过请求标识与事件关联；真实 BE 写入后断开 HTTP 确认，仍确认原 label 与行键；独立 TCP Kafka 黑洞验证发送不阻塞及有界超时/watchdog。

上述场景现已迁入 Kubernetes Job，由 `make k8s-test` 重现，结果保存在 `.tmp/k8s-collection/`。

G0–G5 仍须独立完成：私有镜像/真实 Auth、HTTP2 慢上传与断开/热更新故障交叉、真实 Pod 崩溃及 rebalance 压测、Kafka 保留期丢失后运维恢复、峰值两倍/24 小时/10 分钟 SSE、首包/明细/查询延迟、灰度回退与旧代释放。已有本地证据不等于这些门槛全部通过。

## 归属配置与隔离库

Observer 必填 cluster_name、deployment_environment，service_lookup/customer_lookup 各有可空 uri。

非空 URI 使用 HTTP/HTTPS 和独立 x-remote-data 凭据，空 URI 采用[本地来源](spec/identity-lookup.md#身份来源)；未启用接口时不要求第三方 Secret。

Wasm 先按 Host 筛选，非法 Host 不建立观察；invalid_host 仍为历史诊断契约保留。两事件复用快照，客户失败使 identity_status=invalid，但不单独影响 usage_eligible；用量资格由观察完整度、用量状态和质量异常决定。客户/API Key 报表仍需过滤未知归属。

Consumer 的 doris.database、DSN、Stream Load 和证据/巡检 SQL 使用同一经过校验的库名。初始化使用 `python3 scripts/render_doris_sql.py --database 数据库 migrations/doris/metering/001_init.sql`，对其余初始化 SQL 同样渲染。

本地默认 metering_development，新 Kubernetes 测试每次用 metering_k8s_<run-id>；不修改旧 metering 库及其消息，清理保留测试库作为证据。

普通 Docker 联调使用合成 token 和隔离明文网络；生产/真实密钥只允许已验证的网格 mTLS/TLS。

数据库字段及每张表的作用见[数据库表与字段文档](doris-database-schema.md)。全部表和字段注释直接随初始化脚本创建，数据库字典通过隔离库的实际元数据校验后生成。

## 用户与扩展请求头

见[请求头采集配置、预算与查询](spec/request-collection.md#请求头与用户用量查询)。

## 组件日志与 LOG_LEVEL

Observer、Consumer 和 usage-worker 在启动时读取环境变量 `LOG_LEVEL`，支持 `debug`、`info`、`warn`、`error`，忽略大小写和首尾空格。

默认 `info`；非法值告警并回退到 `info`，修改后重启生效。Wasm 只输出必要的 INFO/WARN/ERROR；其 `debug` 与 `info` 输出范围相同。

日志使用单行可读文本，Go 服务写 stderr，Wasm 写 Envoy 日志。字段包括时间、等级、组件、事件及调用阶段、耗时、协议状态和安全提取的错误原因。DEBUG 用于观察生命周期、缓存、批次 offset、刷新任务及阶段耗时；不输出正文、密钥、认证头、完整 DSN、SQL 或 SQL 参数。

SQL 错误记录错误码和 SQLState，不直接打印可能含数据或凭据的服务端消息。

配置校验失败逐条记录 `event=configuration_validation_failed`，包含 `config_source`、`config_field`、`error_code`、`reason` 和 `expected`；数值超限附带 `actual`，字段之间的约束附带 `related_field`。

字段使用完整路径及从 0 开始的数组下标，例如 `observer.service_lookup.cache.ttl_seconds`、`consumer.initial_offsets[1].offset`、`routes[0].paths[2]`。

成功解码后，汇总当前校验阶段的独立错误；静态配置通过后再检查本地凭据和证书。每阶段最多输出 32 条明细，退出摘要包含 `error_count` 和 `omitted_count`。

文件不存在、JSON 语法或类型错误导致无法完整解码时，先报告该错误；JSON 错误尽可能附带 `byte_offset`、`line` 和按字节计数的 `column`，不校验未完整解码的配置。

Envoy Struct 的字段类型错误同样定位到配置字段，但其中的 JSON 位置指转换后的 JSON，不是源 YAML 行号。

```text
level=ERROR event=configuration_validation_failed component=consumer config_source=configs/consumer.json error_code=config_consumer config_field=consumer.max_batch_rows reason=out_of_range expected="[1, 20000]" actual=20001
level=ERROR event=configuration_validation_failed component=consumer config_source=configs/consumer.json error_code=doris_dsn config_field=doris.dsn_env reason=environment_variable_empty expected="nonempty Doris DSN" env_name=DORIS_DSN
level=ERROR event=plugin_configuration_failed component=wasm error_count="3" omitted_count="0" action="passthrough"
```

`environment_variable_empty` 表示对应环境变量未设置或为空；`invalid_dsn` 表示 DSN 格式错误；`database_mismatch` 表示 DSN 中的数据库与 `doris.database` 不一致。

`file_read_failed`、`invalid_ca_pem`、`certificate_key_mismatch` 分别表示文件读取、CA 格式和证书密钥配对问题，读取错误保留安全的系统原因。

环境变量只记录合法变量名；配置字符串、凭据值、URL 和 DSN 不作为出错值输出，未知字段名只显示有界的标识符。先修正配置字段或 Secret，再重启对应组件。Wasm 配置失败仍返回初始化成功并禁用采集，日志明确标记 `action=passthrough`。

运行时日志区分额度类型及当前占用、Producer 不可用与队列条数/字节不足、gRPC host 状态与关闭状态、Doris 已知写入状态和行数差异、归属响应校验原因、汇总任务阶段及 Lease 资源类型。

未知服务端状态归类为 `unrecognized`，不原样输出。资源不足导致漏采为 WARN，依赖操作失败为 ERROR；正常关闭、采集关闭和正常缺失 usage 不新增错误日志。

`action` 说明跳过观察、停止请求体采集、保留额度或暂停分区等实际处理。

```sh
LOG_LEVEL=debug ./dist/observer --config configs/observer.local.json
LOG_LEVEL=debug ./dist/consumer --config configs/consumer.local.json
LOG_LEVEL=debug ./dist/usage-worker --config configs/usage-worker.local.json --once
# Compose 将宿主 LOG_LEVEL 传给这三个服务及 gateway，配置变化后重新创建容器
LOG_LEVEL=debug docker compose -f deploy/local/compose.yaml up -d observer consumer gateway
# Kubernetes 环境变量变更会触发 Deployment 滚动
kubectl --context CONTEXT -n metering set env statefulset/llm-token-stats-observer LOG_LEVEL=debug
kubectl --context CONTEXT -n metering set env deployment/llm-token-stats-consumer LOG_LEVEL=debug
kubectl --context CONTEXT -n metering set env cronjob/llm-token-stats-usage-worker LOG_LEVEL=debug
```

对生产已有网关，在 `istio-proxy` 容器中设置 `LOG_LEVEL=info`，并将 `wasm:info` 合并到 Pod 模板的 `sidecar.istio.io/componentLogLevel` 注解，保留其他组件的既有设置，完成滚动后再启用或重推插件。

独立 Envoy 使用 `--component-log-level wasm:info`；其全局等级可以继续保持 warning。EnvoyFilter 的 `vm_config.environment_variables.host_env_keys` 仅包含 `LOG_LEVEL`。

Wasm 使用最小 WASI 环境读取，不引入文件系统或进程退出 ABI。

同类故障首次立即详细输出，之后每 30 秒汇总重复次数及最近原因，成功后记录恢复。聚合状态、日志队列与单条字段长度均有界，不按请求 ID 建聚合键。输出阻塞或队列满时允许丢日志，Observer/Consumer 的 `/metrics` 提供 `metering_logs_dropped_total`，Observer 另保留归属查询丢失计数。

Wasm 日志在 tick 中、业务恢复处理之后输出，每轮最多 8 条；最多缓存 64 条，满时丢弃并在后续汇总。关闭或退出阶段可能丢失尚未输出的日志。

客户端初始化日志不代表外部连接成功；网络连接、Kafka 投递、Doris 可见性和汇总刷新各自记录实际结果。正常取消、正常关闭和空轮询超时不当作依赖故障。

## 网关与 Observer 性能配置

观察时长只通过 Wasm 的 `observation_max_ms` 配置：省略时及模板默认均为 1800000 ms（30 分钟），显式配置允许范围 1–3600000 ms（最多 1 小时），不接受 0 或 null。

Observer 不接受 `max_observation_ms`，从接纳观察开始固定 1 小时＋5 秒执行兜底清理；正常结束、取消或传输失败会提前清理。升级时从旧 ConfigMap 删除该字段，先滚动完成 Observer，再更新 Wasm 及 EnvoyFilter。

这不会改变 2 秒 ACK/结束确认期限、8 MiB 累计响应采集上限和 Pod 资源额度。调高上限不会让正常结束的请求额外驻留；实际长流的观察并发与 RSS 仍需单独验收，既有 60 秒负载结果不能替代 30 分钟或 1 小时容量验证。

Wasm 的 `metrics_enabled` 默认 `false`，关闭插件自定义 Prometheus Counter/Gauge 的注册及更新，不关闭额度保护、usage、TTFT/TPOT 或 Observer 指标。启用后资源 Gauge 每秒汇总。

隔离 Kubernetes 回归显式设为 `true` 以核验插件激活及 Host 筛选；容量对照使用默认关闭配置。

Observer 的 `receive_queue_batches=4096`、`receive_queue_bytes=134217728` 为实例级接收队列总额度，每共享传输最多 128 个待处理批次。

先预留解码对象及载荷的保守字节，成功入队后返回累计确认；解析和最终事件处理不阻塞接收确认，满队列只终止采集传输，不重发。累计确认只表明采集帧已入接收队列。

Observer 使用下列参数配置待落盘队列与 Kafka 投递。Kafka 在途额度沿用条数和字节上限。

| 配置字段 | 默认值 | 含义 |
| --- | ---: | --- |
| observer.spool_dir | /var/lib/llm-token-stats/observer | 本副本独占的持久卷目录 |
| observer.spool_max_bytes | 17179869184 | 待发 key 和事件总字节上限，另需为数据库页面、索引和 WAL 留空间 |
| observer.queue_max_records | 16384 | 入口队列条数，JSON 编码前领取槽 |
| observer.queue_max_bytes | 67108864 | 入口队列 key/value 总字节 |
| kafka.producer_batch_bytes | 1048576 | native 单分区批次上限，不超过总字节上限 |
| kafka.producer_linger_ms | 5 | 批次等待窗口；0 表示使用默认值 |
| kafka.producer_delivery_timeout_ms | 10000 | native 事件投递期限 |
| kafka.producer_watchdog_timeout_ms | 12000 | 超龄检查期限，必须晚于投递期限；缺省为投递期限加 2000 ms |

这些队列独立于 Wasm Pod 额度，所有故障继续 fail-open，未知用量保留 null。条数/字节/批量和期限须一起调整；逻辑额度不能替代网关 RSS 增量对照。

Wasm 构建现在同时执行 SDK 的真实 TinyGo/Wasm 缓冲所有权回归，覆盖宿主 malloc 与 Go allocator 两条路径。固定 TinyGo 0.40.1 中，SDK 接管宿主缓冲时解除对应 C 分配登记，保留 Go 引用及零额外复制；升级工具链必须重新验证该运行时适配。

SDK 修改记录见 [PATCHES](../third_party/proxy-wasm-go-sdk/PATCHES.md)。

## 可选请求体输入计数

新增 request_body_max_bytes、request_tokenizer_workers、request_tokenizer_queue_requests 和 request_tokenizer_queue_bytes 配置，均只作用于 Observer。

分词不进入响应解析路径，只写正式请求事件的 usage.input_tokens（estimated/unknown）；响应仍只使用服务端 usage，估算不进入有效用量汇总。

配置、事件顺序和升级步骤见[请求输入 token 估算](spec/request-collection.md)。

### Observer 直写 Doris

手写配置省略 `observer.output_mode` 时，程序取值为 `kafka`。`make package` 生成的默认清单显式设置为 `doris`。设置为 `doris` 后，新事件在同一 SQLite 事务队列提交，再由后台通过 Stream Load 写入 Doris。

每副本按 `observer.doris_batch` 独立攒批。三个参数分别是 `max_batch_rows`（默认 10000）、`max_batch_bytes`（默认 4 MiB，按编码后的 key 与 value 计）和 `flush_interval_ms`（程序默认 60000 ms，离线包配置 300000 ms，从最老事件刷盘开始计时）。

先触发的阈值决定何时写出，每个副本同时处理一个 Doris 批次。连接地址、库名和凭据通过当前 Observer 配置文件的 `doris` 配置指定，配置样例见 [Observer 直写配置](../configs/observer.doris.production.example.json)。

`observer.spool_dir`、`spool_max_bytes`、`queue_max_records`、`queue_max_bytes` 分别控制落盘目录、待发数据容量和落盘前的内存队列条数及字节。

旧 Kafka 下的 spool 与 Producer 限额字段仍可读。新旧字段并存时值须一致。两个投递目标共享此容量。直写会为冻结批次和 SQLite WAL 预留额外文件系统空间。

满盘后保留已提交的积压，新增事件丢弃并计数，业务请求仍继续转发。

**攒批位置与恢复示例**

Observer 先将编码后的事件放入有界内存入口队列，后台分批提交到本副本 PVC 上 SQLite 的 `pending` 表。发送器先按本地记录 ID 顺序读取大小和时间，满足攒批条件后才把选中记录的 key 和事件内容读入内存，校验并编码。

在首次访问 Doris 前，发送器把批次成员、校验结果、写入时间和来源 ID 固定下来，将冻结结果存入 SQLite 的 `direct_batch` 表。原始待发记录保留到确认后回收。

[入口与提交](../internal/producer/spool.go#L118) · [选择与冻结](../internal/producer/direct.go#L68)

例如，一个副本有 20,500 条已提交的有效事件。假设没有先前冻结的小批次、没有新事件加入，所有记录均已等待超过 `flush_interval_ms`，且字节上限没有提前触发。

设置 `max_batch_rows=5000` 时，Doris 恢复后会依次写入四批各 5,000 条，再写最后 500 条。尾批已经等够时间，轮到它时即可发送。行数限制只作用于单批，积压容量受 `spool_max_bytes` 和卷可用空间约束；超过攒批等待时间的记录继续保留。

**写入较慢时的超时与重试**

| 限制 | 当前值 | 作用范围 |
| --- | ---: | --- |
| Stream Load 服务端超时 | 30 秒 | Observer 在每次导入请求中发送的 `timeout` 请求头 |
| HTTP 客户端超时 | 60 秒 | 一次 HTTP 调用，包括连接、重定向和响应读取 |
| Observer 单批单次处理预算 | 300 秒 | 从读取或构建冻结批次开始，所有表的导入、完成凭据查询、事务可见性与行键核验共享剩余时间 |

这三个值目前固定在代码中。`observer.doris_batch.flush_interval_ms` 只控制攒批等待时间。HTTP 调用及 SQL 核验均受本次批次剩余预算约束。

[HTTP 客户端](../internal/doris/store.go#L53) · [Stream Load 与事务核验](../internal/doris/store.go#L184) · [批次处理预算](../internal/producer/direct.go#L182)

Doris 返回 `Publish Timeout` 且加载行数核对通过，或 HTTP 超时导致结果未知时，Observer 在剩余预算内按原 label 查询导入事务。事务达到 `VISIBLE` 后再核对行键。

Doris 明确拒绝导入、加载行数不符或事务已中止时，本次尝试提前结束。处理失败或到期仍无法确认时，整批保留在 SQLite，按带抖动的指数退避自动重试。每个副本串行处理 Doris 批次，一批持续失败会挡住该副本的后续批次。

[事务处理](../internal/doris/store.go#L224) · [重试退避](../internal/producer/spool.go#L176)

每次处理先查 Doris 的 `observer_batch_receipts`。如果上次已完成写入、只是本地回收前进程退出，重启挂回原 PVC 后查到匹配凭据即可回收。

如果查询成功且凭据不存在，就沿用冻结批次和原 label，依次确认明细或拒绝记录、冲突标记、日期通知和完成凭据均可见，再在同一个 SQLite 事务中删除该批待发记录与冻结结果。凭据查询出错也保留整批。汇总仍由 usage-worker 根据日期通知刷新。

[凭据查询](../internal/doris/store.go#L258) · [重试与回收](../internal/producer/direct.go#L182)

只要原 PVC 完好、Observer 能继续运行、Doris 恢复可写且各批次能完成入库校验，已提交到 SQLite 的有效事件就会继续逐批补写。业务转发和采集帧 ACK 均不等刷盘或写库。入口已满、落盘前进程退出、卷空间不足或 SQLite 提交失败时，新事件可能漏采。

上线时先执行 [Doris 升级脚本](../migrations/doris/upgrades/004_observer_direct.sql) 并等待 `SHOW ALTER TABLE COLUMN` 中的 `events_raw` schema change 完成。然后更新 Observer 配置并滚动重启。

保留旧目标连接配置和凭据，直至每个 Observer 的该目标积压归零。Kafka 切直写时还须核对 Consumer 已把各分区提交到 topic 末尾，并确认批次凭据可见，然后下线 Kafka 和 Consumer。

直写切回 Kafka 时先准备好 Kafka 和 Consumer，再滚动重启 Observer，保留 Doris 配置直至旧积压归零。回滚到不支持直写的二进制前先排空直写记录。迁移目标库时也要先排空对应积压。

重点跟踪 `spool_kafka_pending_events`、`spool_doris_pending_events`、各目标的 `pending_bytes`、`oldest_age_ms`、`retry_total` 和 `reclaimed_total`。直写批次另记录条数、字节、耗时与最后成功时间。保留原 PVC 是补发条件。

生产存储容量和故障恢复时长按各副本实际流量及 Doris 恢复吞吐估算。
