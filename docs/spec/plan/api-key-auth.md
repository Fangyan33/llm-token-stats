# API Key 认证与服务授权实现计划

已实现独立 Envoy 认证 Wasm、[测试模拟器](../../../cmd/auth-simulator/main.go)、外部服务接入和 Helm 排队头，可用 `make test-standalone-auth` 验证。Istio 可用 `scripts/render_gateway_filter.py --auth` 单独渲染过滤器。下文的 Redis 授权服务、管理 API 和完整验收仍属计划。接口和权限语义以[功能规格](../api-key-auth.md)为准。以下路径包含拟新增文件。

## 1. 组件与交付顺序

| 阶段 | 代码位置 | 交付与检查 |
| --- | --- | --- |
| 共享规则 | `pkg/credentials/`、`pkg/requestmeta/`、`pkg/upstreamservice/` | 复用候选选择、摘要、用户和 Service 解析 |
| 存储 | `internal/authservice/redis/` | 共享 Redis 独立键空间、真实 Redis 并发与故障测试 |
| 服务 | `cmd/auth-service/`、`internal/authservice/` | HTTP 处理器、判定、配置、日志、指标、探针和 Wasm 静态下载 |
| 网关 | `plugins/auth/` | 独立 Go 模块、TinyGo 构建、Wasm ABI 检查、异步调用与恢复 |
| 部署 | `deploy/auth/`、`scripts/package_distribution.py`、`Makefile` | 镜像、渲染、ECDS、公共 Redis 清单及离线包 |
| 验收 | `scripts/k8s_auth.py`、`scripts/k8s_coexistence.py` | 新增认证测试入口，保留双插件测试并扩展三插件场景 |

先用相同合成请求固定三插件的身份选择结果，再接入真实 Redis 和 Auth Service。最后接入网关，避免只用模拟鉴权响应证明整链路可用。开发使用 Go 1.25.0、TinyGo 0.40.1、Python 3.10+。

## 2. Redis 存储与并发控制

### 2.1 数据布局

复用限流 Redis 连接参数、Secret 和现有持久卷。使用独立的 `auth:v1:` 前缀，不套用 Counter Service 的连接计数前缀。下面的多键操作面向现有单实例 Redis，不假设跨槽脚本可在 Redis Cluster 上执行。

```text
auth:v1:service:ai/deepseek:8080  HASH
    config          {"enabled":true,"exclude_paths":[{"exact":"/health"}]}
    grant:<hash-A>  {"user_ids":["user01","user02"]}
    grant:<hash-B>  {"user_ids":[]}
auth:v1:service:ai/qwen:8080      HASH
    config          {"enabled":false,"exclude_paths":[]}
    grant:<hash-A>  {"user_ids":["user03"]}
auth:v1:key:<hash-A>             SET
    ai/deepseek:8080
    ai/qwen:8080
auth:v1:key:<hash-B>             SET
    ai/deepseek:8080
```

Hash 保存授权事实，Set 用于按 Key 反查与撤销。配置和索引均不设置 TTL。只接受已验证的服务、端口及摘要，读出时按键名补齐资源身份。无独立 Key 表、用户表、匿名授权或用户反向索引。

### 2.2 鉴权读路径

正常请求一次 `HMGET serviceKey config grant:<hash>` 原子读出两个字段。未取得有效 Key 时仅 HGET config，仍须检查服务开关和路径豁免。无本地缓存、无 DNS 或 Kubernetes 查询。设置有界 Redis 超时和请求上下文，给网关 100ms 默认总等待留出传输余量。

```text
authorize(req):
    校验协议，若提供 api_key_hash 则校验摘要格式
    service = req.service
    port = 该推理池已知的固定入口端口
    config, grant, err = read(service, port, req.api_key_hash)
    if err: return dependencyError
    if config 缺失: return bypass(unconfigured)
    if config 非法: return dependencyError
    if !config.enabled: return bypass(disabled)
    if 路径和方法命中任一豁免: return bypass(excluded_path)
    if api_key_hash 缺失: return deny(missing_api_key)
    if grant 缺失: return deny(service_not_allowed)
    if grant 非法: return dependencyError
    if 用户列表为空: return allow(authorized)
    if user_id 缺失: return deny(missing_user_id)
    if user_id 不在列表: return deny(user_not_allowed)
    return allow(authorized)
```

区分 Redis 空字段、空字符串、命令错误和 JSON 解码失败。检查必填字段存在性及类型，禁止把损坏数据解码成零值后判定拒绝。服务端依赖故障返回 5xx 供 Wasm 放行。未启用、路径豁免、正常通过均返回 allowed=true，原因使用固定枚举。按预计每条 100 个用户的规模直接遍历用户数组。

### 2.3 写入与删除

业务代码在执行前完成严格 JSON 校验和规范化。除单字段 HSET 外，关联写入都用 Lua 在 Redis 中一次完成。Lua 运行错误不会自动撤回已执行的写操作，应在第一次写入前检查所有相关键类型、父配置和依赖条件。避免在脚本里扫描整个数据库。

| 操作 | 同一次执行中的顺序 |
| --- | --- |
| PUT config | HSET config，保留所有 grant 字段，包含关闭认证的情况 |
| PUT grant | 检查服务 Hash 中存在 config，缺失返回冲突。HSET grant 后 SADD 反向成员 |
| DELETE grant | HDEL 指定 grant，SREM 对应服务端口，最后一个成员移除后 Set 自然消失 |
| DELETE config | 确认 config 存在且 HLEN 为 1，否则缺失或冲突。HDEL config，不检查 enabled |
| revoke | 按下述快照校验后删除对应 grant 和反向 Set，返回实际 HDEL 数量 |

批量撤销以整次成功脚本为顺序点。不能用多次独立删除后直接清空 Set，避免遗留并发授权。建议实现如下：

```text
revoke(hash):
    读取反向 Set 的成员快照，校验每个 service:port
    将反向键和对应的全部服务 Hash 键作为 KEYS 传给 Lua
    Lua:
        检查反向 Set 类型，SCARD 必须等于快照长度
        对每个成员验证 SISMEMBER、键与成员的对应关系及 Hash 类型
        成员集合变化则不写入，返回 retry
        对每个服务执行 HDEL grant:<hash> 并累加实际删除数
        删除该反向 Set，返回删除数
    仅在明确未写入且返回 retry 时，在管理请求期限内有界重新取快照
    竞争持续或执行结果不确定时返回错误，不声称撤销成功
```

相同成员重新写入但集合没变时，以脚本的执行时刻为准。后执行的 PUT 可重新创建授权。空快照也要在脚本内验证。管理请求超时且执行结果未知时，不盲目重放，以免误删之后新增的授权。每服务 100 个 Key 的预估不能推导出单 Key 的服务总数。实测反向集合扩大时的 Lua 耗时和限流延迟，若无法满足共享 Redis 的时延要求，重新评审批量方案，不静默改为部分成功。

### 2.4 查询与一致性验证

- 服务配置列表用 SCAN 限定服务键前缀并读取 config。按服务查询授权用 HSCAN 匹配 grant 字段。按摘要查询用 SSCAN 后批量读取对应的 Hash 字段。
- 全部授权使用外层服务扫描和内层授权扫描。分页游标保存扫描位置及未消费的批次位置，禁止截断返回后丢弃余项。可用逐服务遍历加分批缓存游标状态，或对固定数据集重读同一批并从偏移恢复。不得把 Redis COUNT 当作严格页大小。校验游标与查询范围，空页不代表结束。
- 列表不承诺跨页事务快照。测试静态集合遍历无遗漏，动态写入时允许重复并按身份去重。发现索引与 Hash 不符时记录固定故障指标，管理接口告知不一致，避免静默宣称已完整撤销。验证备份恢复时同时恢复两类键。

## 3. Auth Service 与网关协作

### 3.1 服务进程

默认两个副本，管理和数据共用 HTTP 监听端口。实现规格中的九个管理操作和 POST /authorize。另提供 /healthz、/readyz、/metrics、/wasm/auth-plugin.wasm。启动不等待 Redis 恢复。区分进程和下载可用性与鉴权依赖状态，避免 Redis 故障使全部下载端点退出服务。依赖异常通过独立指标和恢复日志呈现。

管理处理器复用现有配额管理的参数校验风格，拒绝非法端口、重复 JSON 字段、空摘要、null 白名单及非法规则组合。区分省略与显式 null。日志中不打印完整 URL 查询、请求对象或底层敏感参数。管理接口未提供管理员认证，共用端口时仅按端口放行无法区分管理与业务路径，部署前核对可信来源及入口路由。

### 3.2 Wasm 身份与请求构造

参考[限流请求处理](../../../plugins/rate-limiter/internal/plugin/root.go)及[超时恢复](../../../plugins/rate-limiter/internal/plugin/renewal.go)，独立注册认证插件，去除 Host 白名单、租约、续约、释放和配额状态。

- 复用 [credentials](../../../pkg/credentials/headers.go) 的选择规则。宿主读取请求头失败时直接放行。读取成功后用 FromHeaders 选择首个合法 Key，未选中时省略摘要并继续请求认证服务。验证头不存在、显式空值、重复、非法 Bearer、后备头和真正宿主错误。
- 复用 [requestmeta.UserID](../../../pkg/requestmeta/metadata.go) 对原始用户头选择唯一合法候选。摘要由 Wasm 计算，原始凭证不进入异步状态。独立 Envoy 从 VM 配置取得推理池入口 Service，读取 `:method` 和去掉 Query 的 `:path`，按 JSON 规则转义，禁止静默截断后匹配豁免路径。
- 认证 Wasm 在 VM 启动时复用 [PoolCluster 和 ParseUpstreamCluster](../../../pkg/upstreamservice/service.go) 取得入口 Service 和端口。请求体仅用 `service` 标识推理池，端口保留给本地指标。HTTP authority 使用外部认证服务的主机名和端口。

### 3.3 请求状态机

```text
请求头回调:
    关闭、配置非法、宿主异常、无法设立独立超时 → Continue
    构造请求并登记 stream、调用标识、唯一代次、截止时间
    派发一次异步 HTTP 调用，失败则清理并 Continue
    成功后进入 waiting，返回 Pause

回调或独立定时器:
    只处理代次相符且仍为 waiting 的请求
    已过期时优先放行，迟到拒绝无效
    严格解析响应，只有规格列出的合法拒绝才能发送本地响应
    一次性取得完成权，移除等待记录，恢复正确的 HTTP 上下文
    拒绝且发送成功 → replied，不再恢复
    其他结果或本地响应发送失败 → 恢复请求

业务流结束:
    删除等待状态，不再恢复已关闭流，丢弃后续回调
```

定时器独立于网络回调。对上下文切换或恢复调用失败，区分已关闭和仍存活的请求，参考现有限流恢复机制处理并验证不会无限 Pause。禁止重发认证请求、重复恢复或向已恢复的流发送拒绝。没有额外等待数上限，维护当前等待数和峰值供压测。Wasm 不读取请求体，测试慢上传时也要检查 Envoy 暂停期间的原生缓冲及真实转发。

## 4. 加载、部署与离线包

| 对象 | 目标 |
| --- | --- |
| 项目镜像末段、Deployment、Service | `llm-token-stats-auth-service`，版本沿用 Git tag 或 commit |
| EnvoyFilter | `llm-token-stats-auth-plugin`，独立扩展名和 VM 标识 |
| 下载文件 | `auth-plugin.wasm`，构建后校验代理 ABI 和 SHA-256 |
| 公共 Redis | `options/redis/rate-limiter-redis.yaml` |
| 可选认证 | `options/auth/auth-service-deployment.yaml`、`options/auth/auth-plugin-envoyfilter.yaml` |
| 可选限流 | Counter Service 位于 `01_application/`，Istio 限流插件清单位于 `03_envoyfilter/` |

1. 参考[限流模板](../../../deploy/rate-limiter/rate-limiter-envoyfilter.yaml)生成块 YAML。ECDS 独立加载，设置透传默认配置、`apply_default_config_without_warming: true`、`fail_open: true`、`vm_config.nack_on_code_cache_miss: true`。非法业务配置记录错误并禁用本功能，不能阻止监听器就绪。
2. Istio 默认按认证、采集、限流、router 的顺序执行。启用限流拒绝事件时，限流移到采集之前。独立 Envoy 始终先限流再采集。缺少任一可选插件时其余仍可运行。不能依靠清单应用顺序或仅匹配一个可能不存在的过滤器。核对多种安装先后、重启和更新后的实际监听器与 ECDS。
3. 将 Auth Service 镜像纳入 images.tar，更新 manifest.json、校验和、打包测试及离线部署手册。移动公共 Redis 清单并更新所有消费路径，不复制第二份，不删除再创建 Redis、Service、Secret、PVC。保留旧发行包和旧源码对象命名兼容选项。核对命名空间、密码引用和原有数据。
4. 先确认共享 Redis，再部署 Auth Service，校验下载和摘要。预建关闭的服务配置及授权，部署默认启用的认证过滤器，验证目标网关后逐服务开启。升级前检查现有外部鉴权与头改写，不能自动移除其他访问控制。
5. 回退先关闭认证或撤下本组件过滤器，确认真实监听器和转发恢复后再撤服务。关闭会解除保护，需在变更流程中明确。保留认证数据和共享 Redis，回归已有采集、限流。

## 5. 可观测性

| 位置 | 指标与用途 |
| --- | --- |
| Wasm | auth_requests_total、auth_allowed_total、auth_denied_total、auth_bypassed_total、auth_fail_open_total、auth_duration_seconds，统计网关最终结果与等待耗时 |
| Auth Service | 服务端判定计数、auth_redis_duration_seconds，区分 Redis、解析与配置异常 |

按组件区分网关和服务端计数，避免同一次请求被重复求和。网关在认证服务完全不可达时仍须能记录故障放行。服务和端口仅使用可控的合法身份，未知或未解析目标归为固定值，禁止任意原始字符串作为标签。原因使用固定枚举。验证 Wasm 未加载时借助 Envoy 加载状态和外部探测发现整段旁路。

支持 LOG_LEVEL，周期汇总重复拒绝和失败，首次详细记录，恢复单独记录。仅输出固定原因、受控服务标识和计数，不写管理操作审计，不记录原文 Key、完整摘要、用户白名单、正文或认证头。

## 6. 验收清单

以下均为待执行用例。实现后将可运行的用例名称与选择方式合并到[测试手册](../../testing-guide.md)，实测数据单独放入 docs/verification/。

| 编号 | 场景 | 必须验证 |
| --- | --- | --- |
| A01 | 单测及协议 | 三插件候选选择一致，无合法候选时省略摘要，宿主故障直接放行。严格拒绝响应解析和本地错误格式 |
| A02 | 真实 Redis 与管理 API | 完整替换、空白名单、前置配置、409、开启时直接删除空配置、分页、重复撤销、并发创建与删除、索引一致性和故障恢复 |
| A03 | 授权矩阵 | 同 Key 多服务、同服务多 Key、端口隔离、不同白名单、五种拒绝、关闭再开启、外部撤销、跨副本立即生效 |
| A04 | 实际路由 | 多域名、不同命名空间、subset、加权分支与真实模型标记对应，外部 Cluster 跳过，后续改投边界 |
| A05 | 免认证 | exact、普通 prefix、方法、Query、大小写、编码、点段与重复斜杠，记录网关实际可见路径及上游路径 |
| A06 | 依赖故障 | Redis 不可达、超时、坏 JSON、错误类型、Auth Service 无端点、非 200、未知原因、故障恢复后重新拒绝 |
| A07 | 加载故障 | 首次下载失败、错误摘要、损坏模块、初始化和配置错误、热更新失败。区分默认透传与旧版本仍在生效 |
| A08 | 运行故障 | 网络派发失败、回调缺失、超时与拒绝竞态、迟到回调、断流、本地响应失败。无无限暂停、重复转发或已放行后拒绝 |
| A09 | 共存 | 三插件顺序、任意子集及不同部署顺序。认证拒绝不调用模型、不申请租约，开启[拒绝事件](../gateway-collection.md#网关本地拒绝事件)时上报一对事件；跳过或故障后限流仍可拒绝，采集独立工作 |
| A10 | 发行与恢复 | 检查实际 dist/package、镜像和摘要，单独认证安装、旧限流升级、共享存储保留、回退、日志脱敏和指标 |
| A11 | 独立压测 | 关闭与开启对照，覆盖正常、拒绝、慢服务、断连、长流、慢上传及恢复。记录吞吐、延迟分位数、CPU、RSS、等待峰值、Redis 延迟及对限流影响 |

实现后执行完整 `make test`、`make wasm`、`make package`。新增 `make k8s-test-auth` 并支持显式 kind-kind，运行相关限流回归及采集 coexistence 用例，先通过 `python3 scripts/k8s_collection.py test --list-tests` 核对选择器。性能测试独立执行，记录请求数、并发、流式比例、版本、对照条件和未覆盖负载。

使用 Kubernetes 1.22.17、Istio 1.13.5、istio/proxyv2:1.13.5。每次故障前后用请求标识、响应内容及模型端命中次数证明是否转发，检查监听器、Pod 重启和恢复。核对全部预期 PASS，跳过、失败或 Job 与日志不一致均不计通过。保留本地诊断，每次运行后仅清理本次创建的命名空间。

隔离集群结果不能替代生产 G0–G5。代理进程崩溃、VM 宿主不可用、Pod OOM 等无法由插件独立恢复，必须单列未覆盖边界。
