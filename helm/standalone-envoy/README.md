# 独立 Envoy 推理池

每个 Helm release 部署一个入口 Service、无状态 Envoy Deployment、配置和一个用于发现就绪模型 Pod 的 Headless Service。智能选址或优先级排队会额外部署池内单活 EPP。所有资源均在 release 命名空间内，入口名称等于 release 名。请为每个 release 预留同名及带 `-models`、`-epp` 后缀的资源名。

## 安装

使用 Helm 3，先准备命名空间、模型 Pod 和公共服务。默认使用参考发行包的本地镜像，节点须已导入镜像或在 values 中指定可拉取的仓库与 tag。Envoy 镜像需包含两个 Wasm。EPP 使用已有的 `sfe-inference-epp` 账号，需在本命名空间有 Pod 的 get、list、watch 权限。纯轮询无需该账号。

从仓库根目录执行以下命令。

```sh
kubectl -n ai label pod model-0 model-1 sfe-inference-pool=deepseek
helm upgrade --install deepseek helm/standalone-envoy -n ai \
  -f helm/standalone-envoy/examples/running_requests.yaml
kubectl -n ai get endpoints deepseek deepseek-models deepseek-epp
```

默认入口为 `deepseek.ai.svc.cluster.local:8080`，上游端口为 8000。两个 Wasm 的业务身份为 `ai/deepseek` 和入口 Service 端口。公共 Observer 和 Counter Service 默认在同一命名空间，跨命名空间时可以使用下面的覆盖文件。单段主机名按本命名空间的 cluster.local 服务解析，带点地址直接交给 DNS。

```yaml
observer:
  host: llm-token-stats-observer.metering.svc.cluster.local.
  port: 9090
counter_service:
  host: rate-limiter-counter-service.limits.svc.cluster.local.
  port: 8080
upstream:
  selector:
    app: vllm
    model: deepseek
epp:
  service_account_name: shared-epp
```

非空选择器整体替换默认标签，要求同时满足所有键值。标签值使用字符串。Chart 不安装模型、公共服务、凭据、存储或 RBAC。卸载使用 `helm uninstall deepseek -n ai`。

## 选址策略

| routing.strategy | 行为 |
|---|---|
| round_robin | 默认由 Envoy 轮询。开启排队后由 EPP 对同分候选轮询 |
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
      premium: 100
      standard: 0
      batch: -10
```

## 排队和故障处理

只允许可信入口访问启用排队的网关。入口必须清除客户端自带的调度头，认证后写入 `x-inference-tier` 和 `x-llm-d-inference-fairness-id`（脱敏的 Key 身份），并防止绕过入口直连。缺失或未知等级使用 standard，缺失身份使用公共身份。等级值必须互异，数值越大越先出队。同级按身份轮询，同一身份先进先出。已运行的请求不被抢占。多个网关同时获得选址结果时，网络时延可能影响模型接收顺序。

开启排队会为 llm-d-router v1.1.0 启用实验插件 qos-contract。EPP 对每个实例取等待数与阈值之比、KV 缓存使用率与阈值之比中的较大值，再按池内实例求平均。默认使用 vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc，阈值分别为 5 和 0.8。指标缺失或过期可能导致等待。默认排队上限为 500 个请求、1 GiB 和 10 秒，内存用量还包括 Envoy 正文副本等开销。队列满、超时或调度失败时直接回退池内轮询，回退请求可能先于排队请求到达模型。

选址仅覆盖带 Content-Length、非空、未压缩、最多 8 MiB 的 POST 请求，路径为 /v1/chat/completions、/v1/completions、/v1/embeddings、/v1/responses。其余请求直接轮询。仅在可信网络使用，EPP 收到正文副本，不接收 API Key 请求头。模型侧不接收调度控制头。EPP 不转发业务，实际请求只下发一次。池内实例须能互相兜底，硬性隔离请分池。空池由 Envoy 返回 503。

采集与限流通过独立 ECDS 加载，加载失败使用 Lua 透传。采集 gRPC 经过 Envoy 内部回环 TCP 监听器，避免远端 DNS 无成员时直接影响 Wasm 开流。公共服务故障放行，正常策略拒绝保留 429。就绪探针只检查监听端口，部署后还应检查 Wasm 加载日志、实际采集事件、限流和模型命中情况。

## 验证

在 Chart 目录执行以下命令。渲染测试依赖 PyYAML。

```sh
helm lint --strict .
python3 tests/test_render.py
helm template deepseek . -n ai -f examples/priority_queue.yaml
```
