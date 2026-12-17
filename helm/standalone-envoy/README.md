# 独立 Envoy 推理池

每个 release 部署独立发行包 `01_application/40-applications.yaml` 中的整套推理池。入口 Service、ConfigMap 和 StatefulSet 使用 release 名，网关 Headless Service 带 `-headless` 后缀，成员 ConfigMap 带 `-upstreams` 后缀。每个 Pod 运行 Envoy、Observer、Counter Service 和 Discovery，默认两个副本。智能选址或优先级排队额外部署带 `-epp` 后缀的单活 EPP。所有对象均在 release 命名空间内。

## 安装

使用 Helm 3，预先在目标命名空间准备独立 Envoy 发行包的公共资源，详见[独立部署手册](../../docs/standalone-deployment.md)。Chart 代替 10-rbac.yaml、30-upstreams.yaml 和 40-applications.yaml，不要对同一池同时应用两者。

- 先部署公共 Redis 和 Doris，并应用 `01_application/20-config.yaml`。确保命名空间及依赖地址正确。默认引用 ConfigMap `llm-token-stats-observer`（键 observer.json，监听 127.0.0.1:9090）及 Secret `llm-token-stats-observer-doris`，可选引用 `llm-token-stats-observer-lookups` 和 `rate-limiter-redis-secret`。
- 将发行包的三个项目镜像导入节点或分别设置 image、observer.image、counter_service.image 的 repository 和 tag。Envoy 镜像需内置 /usr/local/bin/discovery 和三个 Wasm。
- 启用 EPP 前准备 EPP 镜像。升级时移除旧的 epp.service_account_name 配置。

从仓库根目录执行以下命令。

```sh
kubectl -n ai label pod model-0 model-1 sfe-inference-pool=deepseek
helm upgrade --install deepseek helm/standalone-envoy -n ai
kubectl -n ai rollout status statefulset/deepseek
kubectl -n ai get endpoints deepseek deepseek-headless
```

默认入口为 `deepseek.ai.svc.cluster.local:8080`，上游端口为 8000。两个 Wasm 的业务身份为 `ai/deepseek` 和入口 Service 端口。以下示例修改公共配置引用和上游选择器。

```yaml
observer:
  config_map: shared-observer
  doris_secret: shared-observer-doris
redis:
  host: rate-limiter-redis.limits.svc.cluster.local
  port: 6379
upstream:
  selector:
    app: vllm
    model: deepseek
```

非空选择器整体替换默认标签，要求同时满足所有键值。标签值使用字符串。Chart 不安装模型、公共服务、凭据、存储，自动创建池内 Discovery 只读权限。卸载使用 `helm uninstall deepseek -n ai`。

### 热更新上游实例

`upstream.members` 整体替换默认的 selector 和 port 规则。Pod 必须位于 release 命名空间。每条规则可独立设置 health_check，省略或设置 enabled 为 false 时不主动探测。修改探针随成员配置热更新。

```yaml
upstream:
  members:
    pods:
      - name: model-0
        port: 8000
        health_check:
          enabled: true
          type: http
          port: 8080
          path: /health
          interval: 5s
          timeout: 2s
          healthy_threshold: 2
          unhealthy_threshold: 3
      - selector:
          tier: long
        port: 8100
    external:
      - host: inference.example.com
        port: 9000
        health_check:
          type: tcp
          interval: 10s
```

日常拉入拉出执行 `kubectl -n ai edit configmap deepseek-upstreams`，修改 upstreams.yaml。Envoy 和可选 EPP 分别通过本地文件更新，无需滚动。将变更同步到 Helm values，避免后续升级覆盖。去重、空池和故障规则见[成员管理](../../docs/standalone-deployment.md#成员管理与验证)。

### 本地存储和升级

Observer 将 SQLite 写入每个 Pod 自己的 emptyDir，不创建 PVC。容器重启时保留，Pod 删除或滚动更新会清空本地数据。升级前请排空未投递记录。旧版带 PVC 的 StatefulSet 需要重建，旧 PVC 请在确认数据后另行处理。由旧 Chart 的单容器 Deployment 迁移时，先准备好公共配置和 Secret，建议通过新 release 验证并切流。

## 外部认证

默认关闭。启用前用当前源码构建包含 `/opt/wasm/auth-plugin.wasm` 的 Envoy 镜像并指定新 tag。旧版默认镜像缺少插件时会透传请求。外部服务需提供 [POST /authorize](../../docs/spec/api-key-auth.md)，仅在可信网络内使用 HTTP。

```yaml
auth:
  enabled: true
  host: auth.ai.svc.cluster.local
  port: 8080
  timeout_ms: 100
  log_level: info
```

认证先于限流和采集。认证请求通过 `service` 标识推理池入口，例如 `ai/deepseek`，不传 `port` 或 `upstream_cluster`。`auth.port` 是连接外部认证服务的 HTTP 端口。401/403 仅由明确拒绝产生。加载失败、超时或服务异常会放行业务，部署后务必使用已知拒绝样例核对。离线包可使用 `make package DEPLOY_MODE=envoy PACKAGE_ARGS='--pool-name deepseek --auth-host auth.ai.svc.cluster.local --auth-port 8080'`，构建后将其中 Envoy 镜像的 tag 填入 Chart 的 `image.tag`。

同时开启排队时，网关清除客户端传入的两个调度头。授权通过可返回 `{"allowed":true,"reason":"authorized","inference_tier":"high"}`，Wasm 写入 `x-inference-tier` 和 SHA-256 摘要形式的 `x-llm-d-inference-fairness-id`。未知或缺失等级使用 middle，豁免及故障使用 middle 和 anonymous。调度头不会转发到模型。

从仓库根目录执行 `make test-standalone-auth`，需安装 Helm 3 和 PyYAML。该测试用 Docker 启动独立 Envoy，以回环 HTTP mock 验证认证、限流、picker 和模型请求，不验证 EPP 内部出队顺序。

## 选址策略

| routing.strategy | 行为 |
|---|---|
| least_request | 默认与发行包一致，按 Envoy 本地活跃请求数选择实例。开启排队后仍由 Envoy 选址 |
| round_robin | 由 Envoy 轮询。开启排队后由 EPP 对同分候选轮询 |
| running_requests | 从模型推理端口的 HTTP /metrics 读取 vllm:num_requests_running，运行请求较少的实例得分高 |
| context_length | 根据估算输入 Token 数和模型 Pod 上的 llm-d.ai/context-length-range 标签过滤并评分 |
| weighted | 上下文范围过滤后按上下文匹配分和运行请求数得分加权求和，最高分胜出，同分轮询 |

上下文标签示例为 `0-8192` 和 `8193-131072`，两端都包含。无范围标签的实例仍可入选。估算值可能与模型 tokenizer 不同。权重是 1 到 100 的整数，无需合计为 100。以下示例同时启用两项评分和优先级排队。

```yaml
routing:
  strategy: weighted
  weights:
    context_length: 8
    running_requests: 4
  priority_queue:
    enabled: true
    priorities:
      high: 100
      middle: 0
      low: -10
```

## 排队和故障处理

关闭内置认证且启用排队时，只允许可信入口访问网关。入口必须清除客户端自带的调度头，认证后写入 `x-inference-tier` 和 `x-llm-d-inference-fairness-id`（脱敏的 Key 身份），并防止绕过入口直连。缺失或未知等级使用 middle，缺失身份使用公共身份。等级值必须互异，数值越大越先出队。同级按身份轮询，同一身份先进先出。已运行的请求不被抢占。多个网关同时获得选址结果时，网络时延可能影响模型接收顺序。

开启排队会为 llm-d-router v1.1.0 启用实验插件 qos-contract。EPP 对每个实例取等待数与阈值之比、KV 缓存使用率与阈值之比中的较大值，再按池内实例求平均。默认使用 vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc，阈值分别为 5 和 0.8。指标缺失或过期可能导致等待。默认排队上限为 500 个请求、1 GiB 和 10 秒，内存用量还包括 Envoy 正文副本等开销。队列满、超时或调度失败时回退池内原生策略，回退请求可能先于排队请求到达模型。

选址仅覆盖带 Content-Length、非空、未压缩、最多 8 MiB 的 POST 请求，路径为 /v1/chat/completions、/v1/completions、/v1/embeddings、/v1/responses。其余请求使用池内原生策略（least_request 使用最少请求，其余使用轮询）。仅在可信网络使用，EPP 收到正文副本，不接收 API Key 请求头。启用 EPP 时模型侧不接收调度控制头。EPP 不转发业务，实际请求只下发一次。池内实例须能互相兜底，硬性隔离请分池。空池由 Envoy 返回 503。

采集与限流通过独立 ECDS 加载，加载失败使用 Lua 透传。Envoy 在 Pod 内通过 127.0.0.1:9090 连接 Observer，通过 127.0.0.1:8081 连接 Counter Service。依赖故障放行，正常策略拒绝保留 429。就绪探针只检查监听端口，部署后还应检查 Wasm 加载日志、实际采集事件、限流和模型命中情况。

## 验证

在 Chart 目录执行以下命令。渲染测试依赖 PyYAML。

```sh
helm lint --strict .
python3 tests/test_render.py
helm template deepseek . -n ai -f examples/priority_queue.yaml
```
