# 一、llm-d Flow Control 是什么

**llm-d Flow Control 是一个面向大模型推理服务的请求排队、优先级调度、公平调度和过载保护系统。**

它是 llm-d-router 的一部分，运行在 EPP（Endpoint Picker，推理实例选择器）中。

它主要解决以下几个问题：

1. 推理实例已经满载时，新请求应该怎么办？
2. VIP 用户和普通用户同时发起请求，应该优先处理谁？
3. 一个用户一次性提交了 1000 个请求，如何避免其他用户一直等待？
4. 在线对话和离线批处理共享 GPU 时，如何保障在线对话体验？
5. 如何避免过多请求进入推理引擎，导致所有用户的生成速度下降？
6. 如何在 GPU 有空闲资源时，尽可能提高资源利用率？

结合你正在设计的推理服务池，我认为它非常值得引入，尤其适合**多个用户、多个 API Key、多个业务系统共享一组 GPU 资源**的场景。

以下内容主要依据 [llm-d-router v1.1.0](https://github.com/llm-d/llm-d-router/releases/tag/v1.1.0) 的架构说明和官方在线文档。部分高级能力来自开发版文档，我会单独说明。

---

# 二、为什么需要 Flow Control

假设你有一个推理服务池，包含两个 vLLM 实例。

```text
                DeepSeek 推理服务池
                  │             │
                  ▼             ▼
                Pod A         Pod B
               4 × GPU       4 × GPU
              最佳并发 20    最佳并发 20
```

假设经过实际压测，每个实例在并发 20 时能够保持较好的推理性能。

整个池比较合适的并发就是 40。

现在有三个业务系统同时使用这个池。

| 业务系统 | 优先级 | 到达请求数 |
|---|---|---:|
| 在线智能客服 | 高 | 10 |
| 内部办公助手 | 普通 | 30 |
| 离线文档分析 | 低 | 500 |
| 合计 | | 540 |

## 2.1 没有 Flow Control

如果离线文档分析先提交了 500 个请求，网关可能直接把请求分配给两个 vLLM 实例。

```text
              500 个离线请求
                     │
                     ▼
                  负载均衡
                ┌────┴────┐
                ▼         ▼
              Pod A     Pod B
              运行 20    运行 20
              等待 230   等待 230
```

此时，在线智能客服又来了 10 个请求。

这些请求可能进入 vLLM 自己的等待队列，排在大量离线请求后面。

即使网关知道这些请求属于 VIP 用户，也很难重新调整已经进入推理引擎的请求顺序。

而且两个实例各自维护等待队列，整个推理服务池缺少统一调度能力。

## 2.2 启用 Flow Control

Flow Control 会尽量把等待请求保留在 EPP 中，控制进入推理实例的请求数量。

```text
                    540 个请求
                        │
                        ▼
          ┌─────────────────────────────┐
          │      llm-d Flow Control     │
          │                             │
          │ 高优先级队列       10 个请求 │
          │ 普通优先级队列     30 个请求 │
          │ 低优先级队列      500 个请求 │
          │                             │
          │       统一控制请求下发       │
          └──────────────┬──────────────┘
                         │
                  当前允许并发 40
                         │
                  ┌──────┴──────┐
                  ▼             ▼
                Pod A         Pod B
                运行 20        运行 20
```

当某个推理实例完成一个请求，释放出一个可用位置，Flow Control 就可以重新决定下一个请求应该下发给谁。

如果高优先级队列中有请求，就优先下发高优先级请求。

**这样，即使离线任务比在线任务先到达，尚未下发的离线请求也可以让在线请求先执行。**

这是 Flow Control 最核心的价值。

官方架构说明：[llm-d Flow Control](https://llm-d.ai/docs/dev/architecture/router/flow-control)。

---

# 三、Flow Control 在整体架构中的位置

结合你的系统，完整链路可以设计成下面这样。

```text
                        客户端
                           │
                           ▼
              ┌────────────────────────┐
              │   现有 Istio Gateway   │
              │                        │
              │   API Key 认证         │
              │   并发限流             │
              │   Token 用量限流       │
              │   用量采集             │
              └────────────┬───────────┘
                           │
                           ▼
              ┌────────────────────────┐
              │    推理路由 Envoy      │
              └────────────┬───────────┘
                           │ ext_proc
                           ▼
     ┌────────────────────────────────────────────┐
     │               llm-d-router                 │
     │                                            │
     │  ┌──────────────────────────────────────┐  │
     │  │          Flow Control                │  │
     │  │                                      │  │
     │  │   请求分类、排队、优先级、公平性      │  │
     │  │   队列容量限制、等待超时、饱和检测    │  │
     │  └──────────────────┬───────────────────┘  │
     │                     │                      │
     │                     ▼                      │
     │  ┌──────────────────────────────────────┐  │
     │  │         Request Scheduler            │  │
     │  │                                      │  │
     │  │   上下文长度过滤、实例负载打分        │  │
     │  │   KV Cache 感知、Prefix Cache 感知    │  │
     │  │   选择最终推理实例                    │  │
     │  └──────────────────┬───────────────────┘  │
     └─────────────────────┼──────────────────────┘
                           │ 返回目标实例
                           ▼
                         Envoy
                           │
                ┌──────────┼──────────┐
                ▼          ▼          ▼
              Pod 1      Pod 2      Pod 3
```

llm-d-router 内部有两个非常重要的决策阶段。

| 组件 | 负责解决的问题 |
|---|---|
| Flow Control | 这个请求什么时候可以执行？应该先执行谁？ |
| Request Scheduler | 这个请求应该交给哪个推理实例执行？ |

例如：

```text
Flow Control
    当前服务池已满，先排队。
    有一个请求完成了，选择 VIP 用户 A 的请求。

Request Scheduler
    用户 A 的输入为 32K Token。
    Pod 1 不支持 32K，过滤。
    Pod 2 当前负载 80%。
    Pod 3 当前负载 30%。
    选择 Pod 3。
```

这两个阶段可以独立配置，组合使用。

参考 [llm-d-router v1.1.0 架构说明](https://github.com/llm-d/llm-d-router/blob/v1.1.0/docs/architecture.md)。

---

# 四、Flow Control 的核心数据结构

理解下面五个概念，基本就能理解整个 Flow Control。

| 概念 | 中文含义 | 作用 |
|---|---|---|
| InferenceObjective | 推理目标 | 定义业务优先级 |
| Priority Band | 优先级分组 | 将相同优先级的请求归为一组 |
| Fairness ID | 公平调度身份 | 区分不同租户、用户或 API Key |
| Flow | 请求流 | 同一身份、同一优先级的请求队列 |
| Saturation Detector | 饱和检测器 | 判断推理服务池是否还能接收请求 |

## 4.1 InferenceObjective：推理目标

这是一个 Kubernetes 自定义资源，用来描述请求的优先级。

例如定义三个优先级。

| 名称 | 优先级 | 用途 |
|---|---:|---|
| premium | 100 | VIP、核心业务 |
| standard | 0 | 普通业务 |
| batch | -10 | 离线任务 |

对应配置如下。

```yaml
apiVersion: llm-d.ai/v1
kind: InferenceObjective
metadata:
  name: premium
  namespace: ai
spec:
  priority: 100
  poolRefs:
    - name: deepseek-v3
```

```yaml
apiVersion: llm-d.ai/v1
kind: InferenceObjective
metadata:
  name: standard
  namespace: ai
spec:
  priority: 0
  poolRefs:
    - name: deepseek-v3
```

```yaml
apiVersion: llm-d.ai/v1
kind: InferenceObjective
metadata:
  name: batch
  namespace: ai
spec:
  priority: -10
  poolRefs:
    - name: deepseek-v3
```

优先级数值越大，调度优先级越高。

负数表示允许在资源紧张时被优先舍弃的低优先级任务，实际是否拒绝、驱逐取决于相关配置。

需要注意，较早版本的 InferenceObjective 使用 `llm-d.ai/v1alpha2` 和 `poolRef`，部署时必须匹配对应版本的 CRD。

---

## 4.2 Fairness ID：公平调度身份

假设你的认证服务中保存了以下 API Key 信息。

| API Key | 所属租户 | 优先级 |
|---|---|---|
| Key A | 公司 A | premium |
| Key B | 公司 B | premium |
| Key C | 公司 C | standard |
| Key D | 公司 D | standard |
| Key E | 公司 E | batch |

认证成功后，网关可以注入两个请求头。

```http
x-llm-d-inference-objective: premium
x-llm-d-inference-fairness-id: company-a
```

llm-d-router 通过第一个 Header 找到对应的 InferenceObjective，得到优先级 100。

通过第二个 Header 得到公平调度身份 `company-a`。

最终形成一个 Flow。

```text
FlowKey = (FairnessID, Priority)

FlowKey = (company-a, 100)
```

每一个不同的 FlowKey 都可以拥有独立的内存队列。

```text
Priority = 100
    ├── company-a
    │      └── A1 A2 A3 A4 A5
    │
    └── company-b
           └── B1 B2 B3

Priority = 0
    ├── company-c
    │      └── C1 C2 C3
    │
    └── company-d
           └── D1 D2 D3 D4

Priority = -10
    └── company-e
           └── E1 E2 E3 E4 E5 E6 ...
```

如果没有提供 Fairness ID，同一个优先级的请求会进入公共分组。

如果没有提供 InferenceObjective，默认优先级为 0。

这两个 Header 正是官方为上游认证网关提供的集成方式。参考 [Flow Control 请求分类机制](https://llm-d.ai/docs/dev/architecture/router/flow-control)。

### Fairness ID 应该使用什么？

结合你现有的系统，可以有四种选择。

| Fairness ID | 调度粒度 | 适用场景 |
|---|---|---|
| `api_key_hash` | 每个 API Key | 按 Key 公平使用资源 |
| `user_id` | 每个用户 | 多用户共享一个 API Key |
| `customer_id` | 每个客户 | 企业客户之间公平调度 |
| `tenant_id` | 每个租户 | 多租户平台 |

**我建议第一阶段使用 `api_key_hash`，如果一个客户可以持有多个 API Key，优先考虑使用 `customer_id`。**

否则某个客户申请 10 个 API Key，就有可能获得其他客户 10 倍的轮询调度机会。

另外，不应该允许客户端自行指定优先级和 Fairness ID，必须由认证网关清除客户端提供的值，再根据可信认证结果重新注入。

---

# 五、三级调度机制

这是 Flow Control 最重要的一部分。

它选择下一个请求时，会依次执行三个层次的决策。

```text
第一级：Priority
        选择哪个优先级？
                │
                ▼
第二级：Fairness
        选择这个优先级下的哪个用户？
                │
                ▼
第三级：Ordering
        选择这个用户的哪个请求？
```

## 5.1 第一级：优先级调度

假设当前存在以下等待请求。

```text
优先级 100    A1 A2 B1 B2
优先级   0    C1 C2 D1 D2
优先级 -10    E1 E2 E3 E4
```

按照默认严格优先级策略，先处理优先级 100 的请求。

当优先级 100 队列清空，才处理优先级 0。

最后处理优先级 -10。

```text
100 → 0 → -10
```

### 这里有一个非常重要的特点

优先级 100 和优先级 10，并不代表前者获得 10 倍资源。

它表示前者优先被调度。

例如：

```text
VIP 请求持续不断
       │
       ▼
优先级 100 队列始终不为空
       │
       ▼
优先级 0 队列可能长期得不到处理
```

这就是低优先级请求饥饿问题。

如果你需要保证普通用户始终获得一定比例的 GPU 资源，仅靠严格优先级无法满足，需要另外设计容量预留、资源隔离或者其他调度策略。

---

## 5.2 第二级：公平调度

这个机制用于解决同一优先级下，不同用户之间的资源争抢问题。

假设公司 A 和公司 B 都是 VIP 用户。

```text
公司 A 提交了 1000 个请求
公司 B 提交了    3 个请求
```

### 默认策略：Global Strict

插件名称：

```text
global-strict-fairness-policy
```

配合默认 FCFS 排序时，按照整体到达顺序处理。

```text
A1 A2 A3 A4 A5 ... A999 A1000 B1 B2 B3
```

如果公司 A 的请求先到达，公司 B 就可能等待很长时间。

### 轮询策略：Round Robin

插件名称：

```text
round-robin-fairness-policy
```

每个用户轮流获得一次下发机会。

```text
公司 A 队列    A1 A2 A3 A4 A5 A6 ...
公司 B 队列    B1 B2 B3

调度顺序：

A1 → B1 → A2 → B2 → A3 → B3 → A4 → A5 ...
```

即使公司 A 一次性提交了大量请求，也不会完全占据同优先级的所有出队机会。

这是我比较推荐你使用的策略。

**需要注意，启用 Flow Control 并不会自动启用 Round Robin，必须显式配置。**

官方默认配置采用 `global-strict-fairness-policy` 和 `fcfs-ordering-policy`。

参考 [llm-d Flow Control 操作指南](https://llm-d.ai/docs/dev/operations/traffic/flow-control)。

### 轮询公平不等于算力公平

这一点对你的业务尤其重要。

假设两个用户分别提交以下请求。

| 用户 | 每次输入 | 调度次数 | 总输入 Token |
|---|---:|---:|---:|
| A | 1M | 10 | 10M |
| B | 10K | 10 | 100K |

两个人各获得了 10 次请求下发机会。

但是用户 A 的输入 Token 总量是用户 B 的 100 倍。

实际 GPU 消耗还受到输出长度、缓存命中和批处理效率影响。

如果未来希望按真实资源消耗实现公平调度，需要进一步考虑 Token 成本、预计计算量等因素，不能直接把请求轮询视为算力均分。

---

## 5.3 第三级：请求排序

当已经选定优先级和用户时，还需要确定该用户的哪个请求先执行。

默认使用：

```text
fcfs-ordering-policy
```

即 First Come First Served，先到先服务。

例如：

| 请求 | 到达时间 | 输入 Token |
|---|---|---:|
| A1 | 10:00:01 | 100K |
| A2 | 10:00:02 | 1K |
| A3 | 10:00:03 | 20K |

默认顺序为：

```text
A1 → A2 → A3
```

Ordering Policy 提供了独立扩展位置，未来可以考虑实现其他排序方式。

例如：

- 最早截止时间优先。
- 短请求优先。
- 等待时间越长，优先级越高。
- 预计计算成本较低的请求优先。

这些属于可扩展方向，具体内置插件需要按选定发行版本确认。

---

# 六、完整调度过程举例

假设推理服务池现在仅允许同时运行 3 个请求。

有以下等待队列。

```text
优先级 100
    用户 A    A1 A2 A3
    用户 B    B1 B2

优先级 0
    用户 C    C1 C2
    用户 D    D1 D2

优先级 -10
    用户 E    E1 E2
```

配置如下：

- 严格优先级。
- 用户之间 Round Robin。
- 用户内部 FCFS。
- 不允许驱逐已经运行的请求。

假设所有请求都已进入等待队列，且每次恰好释放一个位置，可能产生以下调度过程。

| 时间 | 完成请求 | 新下发请求 | 正在运行 |
|---|---|---|---|
| T0 | — | A1、B1、A2 | A1、B1、A2 |
| T1 | A1 | B2 | B2、B1、A2 |
| T2 | B1 | A3 | B2、A3、A2 |
| T3 | A2 | C1 | B2、A3、C1 |
| T4 | B2 | D1 | D1、A3、C1 |
| T5 | A3 | C2 | D1、C2、C1 |
| T6 | C1 | D2 | D1、C2、D2 |
| T7 | D1 | E1 | E1、C2、D2 |

假设此时又到达一个 VIP 请求 A4。

```text
正在运行：

E1、C2、D2

等待队列：

优先级 100   A4
优先级 -10   E2
```

下一个位置释放时：

```text
优先选择 A4
```

已经运行的 E1 会继续执行。

这个特点对于流式推理非常重要，普通用户已经开始生成的响应可以保持连续。

---

# 七、如何判断推理服务池是否已经满载

Flow Control 通过 **Saturation Detector（饱和检测器）** 判断是否应该继续向后端下发请求。

这是它和普通优先级队列相比非常有价值的地方。

目前有两种值得重点关注的实现。

## 7.1 utilization-detector

基于推理实例实际运行指标判断是否饱和。

例如：

```text
                llm-d-router
                     │
              获取推理实例指标
                     │
        ┌────────────┼────────────┐
        ▼            ▼            ▼
      Pod A        Pod B        Pod C
      KV 90%       KV 60%       KV 95%
      等待 10      等待 0       等待 20
```

调度器根据指标判断还有哪些实例具备接收请求的能力。

llm-d-router v1.1.0 架构文档列出的默认实例过滤条件包括：

| 判断条件 | 默认值 |
|---|---:|
| KV Cache 使用率达到 | 80% |
| 有效等待队列长度达到 | 5 |
| 指标过期时间超过 | 200ms |
| 指标缺失 | 视为不可正常评估 |

这里的等待队列会考虑正在进行 KV 传输的请求。

还需要注意，作为实例过滤器运行时，如果所有实例都将被过滤，它会保留所有实例作为兜底。Flow Control 层的池级下发判断和实例过滤属于不同环节。

参考 [llm-d-router v1.1.0 默认插件配置](https://github.com/llm-d/llm-d-router/blob/v1.1.0/docs/architecture.md#defaults)。

### 优点

- 能感知推理实例实际负载。
- 能感知其他入口发往推理实例的请求。
- 能反映不同输入长度造成的资源消耗差异。
- 可以根据实例状态动态变化。

### 缺点

指标存在延迟。

例如：

```text
10:00:00.000    获取到 KV Cache 使用率 30%
10:00:00.010    接收 100 个新请求
10:00:00.020    仍然使用之前的 30% 指标
10:00:00.030    又接收 100 个新请求
10:00:00.100    获取到最新指标，KV Cache 已经 98%
```

在突发流量下，仅依靠轮询指标可能来不及控制进入推理引擎的请求数量。

---

## 7.2 concurrency-detector

基于 EPP 跟踪的在途请求数量进行控制。

例如已经通过压测得知，一个推理实例比较合适的并发是 20。

可以配置：

```yaml
- type: concurrency-detector
  parameters:
    maxConcurrency: 20
    concurrencyMode: requests
    headroom: 0.0
```

`maxConcurrency` 是按模型服务副本设置的并发阈值。

在同构实例和上述配置的简化情况下：

| 健康推理实例数 | 每实例并发 | 池目标总并发 |
|---|---:|---:|
| 1 | 20 | 20 |
| 2 | 20 | 40 |
| 3 | 20 | 60 |
| 5 | 20 | 100 |

请求下发和完成时，EPP 可以基于自己跟踪的请求生命周期更新状态，减少依赖外部指标刷新带来的延迟。

官方运行指南也推荐生产部署重点考虑 `concurrency-detector`，并强调需要根据模型、硬件和请求分布压测确定阈值。

参考 [Flow Control 生产调优指南](https://llm-d.ai/docs/dev/operations/traffic/flow-control)。

### 优点

- 能更快地感知自身下发的请求。
- 突发流量控制更直接。
- 比较容易理解和调优。
- 不必完全依赖 GPU 指标更新周期。

### 缺点

- 需要提前压测确定合理并发。
- 一个 1K 请求和一个 1M 请求，在 requests 模式下都算一个请求。
- 需要考虑绕过 EPP 的请求。
- 多个独立 EPP 之间需要考虑状态一致性。

## 7.3 两种方式比较

| 对比项 | utilization-detector | concurrency-detector |
|---|---|---|
| 判断依据 | 推理实例实际运行指标 | EPP 跟踪的并发 |
| 指标延迟影响 | 较明显 | 较小 |
| 突发请求控制 | 可能滞后 | 较及时 |
| 感知其他入口的流量 | 可以 | 需要额外协调 |
| 感知输入长度造成的负载变化 | 可以间接感知 | requests 模式较弱 |
| 是否需要预先确定并发阈值 | 不一定 | 需要 |
| 是否为默认检测器 | 是 | 否 |

### 对你的建议

我建议初期采用：

```text
Flow Control
    使用 concurrency-detector 控制总体下发并发

Request Scheduler
    使用真实运行请求数、等待队列、KV Cache 选择实例
```

这样既能控制突发流量，又能利用真实实例负载信息。

考虑到你存在 100K、200K、500K、1M Token 等超大输入场景，建议进一步按照上下文长度进行分池，分别确定合理并发。

---

# 八、队列容量与过载保护

Flow Control 的队列存储在 EPP 内存中。

它支持两个维度的容量限制。

## 8.1 全局队列限制

```yaml
flowControl:
  maxRequests: "1000"
  maxBytes: "2Gi"
  defaultRequestTTL: "30s"
```

含义如下：

| 参数 | 含义 |
|---|---|
| `maxRequests` | 全部优先级最多等待的请求数 |
| `maxBytes` | 全部等待请求的有效载荷字节上限 |
| `defaultRequestTTL` | 没有其他截止时间时使用的默认等待期限 |

达到容量限制时，新请求会被拒绝。

这里容易混淆两个参数。

```yaml
maxConcurrency: 20
```

表示推理实例允许下发的并发阈值。

```yaml
maxRequests: "1000"
```

表示允许在队列中等待的请求数量。

两者用途不同。

## 8.2 每个优先级独立限制

还可以为每个优先级单独配置队列限制。

```yaml
flowControl:
  maxRequests: "1000"
  maxBytes: "2Gi"

  priorityBands:
    - priority: 100
      maxRequests: "500"
      maxBytes: "1Gi"

    - priority: 0
      maxRequests: "400"
      maxBytes: "768Mi"

    - priority: -10
      maxRequests: "100"
      maxBytes: "256Mi"
```

这样可以避免大量离线任务占满整个队列。

```text
             全局等待队列
┌─────────────────────────────────┐
│ VIP 用户                        │
│ 最多 500 个请求，1 GiB          │
├─────────────────────────────────┤
│ 普通用户                        │
│ 最多 400 个请求，768 MiB        │
├─────────────────────────────────┤
│ 离线用户                        │
│ 最多 100 个请求，256 MiB        │
└─────────────────────────────────┘
```

这是等待队列容量的隔离。

它不会自动为 VIP 用户预留 GPU 执行位置。

## 8.3 官方默认值

根据当前官方配置文档：

| 配置 | 默认值 |
|---|---|
| Flow Control | 关闭 |
| 全局 `maxRequests` | 0，不限制 |
| 全局 `maxBytes` | 0，不限制 |
| `defaultRequestTTL` | 0，依赖客户端上下文截止时间 |
| 单优先级 `maxRequests` | 5000 |
| 单优先级 `maxBytes` | 1G |
| `enableEviction` | false |
| 公平调度 | Global Strict |
| 请求排序 | FCFS |
| 饱和检测 | utilization-detector |

参考 [llm-d EPP 配置说明](https://llm-d.ai/docs/architecture/router/configuration)。

**生产部署一定要显式配置全局队列容量、字节限制和等待期限。**

---

# 九、对超大输入请求的内存影响

这一点与你目前的项目关系非常大。

你当前的采集容量目标是：

- 单 Pod 200 QPS。
- 流式请求持续 60 秒。
- 20% 输入 1M Token。
- 50% 输入 200K Token。
- 20% 输入 500K Token。
- 10% 输入 100K Token。

可以先做一个简单的理论估算。

平均输入 Token 数为：

```text
1,000,000 × 20%
  200,000 × 50%
  500,000 × 20%
  100,000 × 10%

= 410,000 Token
```

假设仅用于容量估算，平均每 Token 对应 3 字节原始文本。

那么一个请求平均正文约为：

```text
410,000 × 3 = 1,230,000 字节
           ≈ 1.17 MiB
```

当处理能力不足，大量请求开始排队时，按照每秒净积压 200 个请求估算：

| 积压时间 | 排队请求数 | 仅原始正文大小 |
|---|---:|---:|
| 1 秒 | 200 | 约 235 MiB |
| 5 秒 | 1000 | 约 1.15 GiB |
| 10 秒 | 2000 | 约 2.29 GiB |
| 30 秒 | 6000 | 约 6.87 GiB |
| 60 秒 | 12000 | 约 13.75 GiB |

这还没有包含：

- Envoy 请求缓冲。
- gRPC ext_proc 传输缓冲。
- Protobuf 编解码。
- JSON 解析后的对象。
- Tokenizer 临时内存。
- Go 堆和垃圾回收开销。
- 请求上下文及连接状态。

实际正文大小取决于语言、Tokenizer、JSON 结构和多模态内容，实际保留几份正文还取决于代理和 EPP 的处理配置。

**`maxBytes: 2Gi` 并不意味着整个 EPP 或 Envoy 的 RSS 最大只有 2 GiB。**

这也是我建议将推理路由层独立部署的重要原因之一。你目前针对采集插件设置的额外 RSS 预算，不适合直接作为推理排队系统的容量预算。

---

# 十、Flow Control 是否支持抢占

支持。官方开发文档中有一个高级能力叫作 **In-Flight Eviction（在途请求驱逐）**。

默认关闭。

```yaml
flowControl:
  enableEviction: false
```

## 10.1 不开启驱逐

假设推理服务池最多执行四个请求。

```text
GPU 正在执行：

Batch-1
Batch-2
Batch-3
Batch-4
```

这时来了一个 VIP 请求。

```text
VIP-1
```

即使它的优先级最高，也需要等待某个正在执行的请求结束。

```text
Batch-2 执行完成

        ↓

VIP-1 开始执行
```

## 10.2 开启驱逐

```yaml
flowControl:
  enableEviction: true
```

当高优先级请求因为容量限制无法下发时，Flow Control 可以选择终止已经下发的负优先级请求，为高优先级请求释放资源。

```text
执行前：

Batch-1
Batch-2
Batch-3
Batch-4

VIP 请求到达

        ↓

终止 Batch-4

        ↓

等待推理引擎实际释放资源

        ↓

VIP-1 开始执行
```

根据官方开发文档，驱逐具备以下约束：

- 只有负优先级的在途请求可以被驱逐。
- 高优先级请求确实受到容量阻塞时才会触发。
- 默认优先选择优先级最低的请求。
- 同等优先级时倾向于选择最近下发的请求。
- 被驱逐的请求需要由调用方决定是否重试。
- GPU 资源是否及时释放，取决于推理引擎能否正确处理中止。

参考 [In-Flight Eviction](https://llm-d.ai/docs/dev/architecture/router/flow-control#in-flight-eviction)。

### 我的建议

**你的系统不要开启这个功能。**

尤其是 SSE 流式接口，用户可能已经收到部分生成内容，此时终止请求会直接影响业务体验。如果 HTTP 响应头已经发送，也不能保证客户端还能收到完整的 429 错误响应。

未来如果有独立的、支持幂等重试的离线任务系统，可以在专门的推理池中考虑开启。

---

# 十一、Flow Control 在什么情况下会拒绝请求

这是接入你现有系统前必须明确的行为。

根据官方开发文档，Flow Control 有以下错误映射。

| 场景 | HTTP 状态码 | `x-llm-d-request-dropped-reason` |
|---|---:|---|
| 等待队列已满 | 429 | `rejected-saturated` |
| 排队超过 TTL，仍有可服务实例 | 429 | `rejected-ttl-expired` |
| 在途请求被驱逐 | 429 | `evicted` |
| 没有可用推理实例 | 503 | `rejected-no-endpoints` |
| 请求上下文取消 | 503 | `rejected-context-cancelled` |
| EPP 优雅关闭时清理等待队列 | 503 | `rejected-shutting-down` |
| 内部处理异常 | 500 | `rejected-internal` |

参考 [Flow Control Failure Modes](https://llm-d.ai/docs/dev/architecture/router/flow-control#failure-modes--error-mapping)。

这意味着即使你设置了：

```yaml
failureMode: FailOpen
```

仍然有可能收到 429、500、503。

原因是 `FailOpen` 主要处理 EPP 不可达等扩展调用故障。

当 EPP 正常工作，并明确返回一个拒绝结果时，这个响应仍然可能被 Envoy 返回给客户端。

### 与你现有系统的冲突

你现有的限流链路明确要求：

> 只有命中有效限流策略时才允许拒绝请求，其他内部故障一律放行。

而原生 Flow Control 对队列满、TTL 超时和内部错误存在主动拒绝行为。

所以直接启用原生 Flow Control，无法自动满足你目前的故障放行要求。

建议将以下行为分别定义清楚。

| 场景 | 建议行为 |
|---|---|
| 推理实例繁忙 | 有界排队 |
| 高优先级请求到达 | 优先下发 |
| 低优先级请求已经执行 | 不允许中断 |
| EPP 不可用 | 降级至普通负载均衡 |
| 负载指标不可用 | 降级至普通调度 |
| Flow Control 内部异常 | 降级放行 |
| 队列已满 | 需要明确是否允许作为独立的过载拒绝策略 |
| 排队超时 | 需要明确是否允许拒绝，或转入其他兼容池 |

部分行为可能需要扩展 llm-d-router 或代理逻辑。

---

# 十二、多个 EPP 副本之间如何实现统一排队

这一点需要特别关注。

Flow Control 的队列是**进程内存队列**，没有使用 Redis 或 Kafka 持久化。

假设部署三个独立工作的 EPP 副本。

```text
         Envoy 负载均衡
          │     │     │
          ▼     ▼     ▼
        EPP1  EPP2  EPP3
          │     │     │
       队列1  队列2  队列3
          │     │     │
          └─────┼─────┘
                ▼
            推理服务池
```

如果三个 EPP 独立接收请求，就可能出现：

```text
EPP1：100 个 VIP 请求正在等待
EPP2：正在下发普通请求
EPP3：正在下发离线请求
```

此时严格优先级只能在各自的调度范围内生效。

如果各自维护并发计数，也不能直接认为已经实现整个推理池的全局并发控制。

## 官方提供的高可用方式

llm-d-router 支持 Leader Election。

```text
                 推理路由 Envoy
                       │
                       ▼
                  EPP Leader
                统一排队和调度
                       │
                       ▼
                   推理服务池

              EPP Standby 1
              EPP Standby 2
```

主 EPP 负责实际调度，备用 EPP 在主实例故障时接管。

官方文档提供了基于 Kubernetes Lease 的选主方式，并说明单 Leader 模式下增加备用副本不会提高实际调度吞吐量。

参考 [llm-d Router 高可用部署](https://llm-d.ai/docs/dev/operations/components/router)。

### 这种方式的限制

- Leader 是实际调度吞吐量的主要限制点。
- Leader 内存中的等待队列不会自动迁移到新 Leader。
- 主实例重启会影响正在等待的请求。
- 切换期间可能进入 FailOpen 降级转发。
- 已经执行的请求与新 Leader 之间的状态恢复需要验证。

结合你的架构，我倾向于初期采用：

```text
每个独立推理服务池
    ├── 1 个 Active EPP
    ├── 1 个 Standby EPP
    └── 多个模型实例
```

再通过多个推理服务池分散调度压力。

这里也需要补充上一轮的一个架构细节。llm-d-router v1.1.0 的架构文档仍列有单 InferencePool、单 EPP 的实现假设，因此不能直接假定官方 Standalone 部署已经支持一个 EPP 统一管理任意多个独立推理池。

---

# 十三、一个适合你当前需求的配置示例

假设：

- 一个推理服务池。
- 每个推理实例目标并发 20。
- 三个优先级。
- 同优先级用户之间轮询。
- 同用户先到先执行。
- 不允许驱逐。
- 最长默认排队时间 10 秒。
- 全局排队正文上限 1 GiB。

下面是参考官方配置结构编写的 Flow Control 配置片段，尚未经过实际部署验证，完整 EPP 配置还需要调度插件、数据源和 Scheduling Profile。

```yaml
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig

featureGates:
  - flowControl

plugins:
  - type: round-robin-fairness-policy

  - type: fcfs-ordering-policy

  - type: concurrency-detector
    parameters:
      maxConcurrency: 20
      concurrencyMode: requests
      headroom: 0.0

flowControl:
  saturationDetector:
    pluginRef: concurrency-detector

  maxRequests: "500"
  maxBytes: "1Gi"

  defaultRequestTTL: "10s"

  enableEviction: false

  defaultPriorityBand:
    maxRequests: "50"
    maxBytes: "64Mi"
    fairnessPolicyRef: round-robin-fairness-policy
    orderingPolicyRef: fcfs-ordering-policy

  priorityBands:
    - priority: 100
      maxRequests: "250"
      maxBytes: "512Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy

    - priority: 0
      maxRequests: "200"
      maxBytes: "384Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy

    - priority: -10
      maxRequests: "50"
      maxBytes: "128Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy
```

这些容量数值仅用于说明配置关系，实际生产参数必须通过压测确定。

---

# 十四、Flow Control 与现有并发限流有什么区别

你现在已经有了自己实现的 Counter Service、Redis 和限流 Wasm。

引入 Flow Control 并不会让现有并发限流失去价值。

两者管理的是不同层面的资源。

| 能力 | 当前并发限流 | llm-d Flow Control |
|---|---|---|
| API Key 独立并发额度 | 支持 | 不是主要能力 |
| Service 共享并发额度 | 支持 | 管理推理池下发容量 |
| 独立额度用满后借用共享额度 | 支持 | 需要另外设计 |
| 按时间段调整并发额度 | 支持 | 需要另外设计 |
| 跨网关副本统一计数 | Redis | 依赖 EPP 调度拓扑 |
| 请求优先级 | 当前没有该调度能力 | 支持 |
| 用户公平排队 | 不支持 | 支持 |
| 等待队列 | 不支持 | 支持 |
| GPU 负载感知 | 不支持 | 支持 |
| KV Cache 感知 | 不支持 | 支持 |
| 超出额度后的处理 | 拒绝 | 排队或拒绝 |
| 请求驱逐 | 不支持 | 可选 |

## 举一个组合使用的例子

假设你对某个推理服务设置：

```text
服务共享并发额度：100

Key A 独立并发额度：50
Key B 独立并发额度：30
Key C 使用共享额度
```

推理池实际由两个实例组成。

```text
Pod 1 最佳并发：20
Pod 2 最佳并发：20
```

当前有：

```text
Key A  40 个请求
Key B  20 个请求
Key C  30 个请求
```

总共 90 个请求，均通过入口并发限流。

进入 Flow Control 后：

```text
             已通过并发限流
                  90 个
                    │
                    ▼
              Flow Control
              ┌─────┴─────┐
              ▼           ▼
           正在执行       排队等待
             40 个         50 个
```

假设 Key A 是 VIP 用户，那么 Key A 的请求在等待队列中拥有更高的下发优先级。

### 这里有一个需要提前决定的业务语义

现有并发限流会在请求进入推理路由层之前获取租约。

这意味着：

```text
入口并发数 = 排队中的请求数 + 推理中的请求数
```

等待队列中的请求也会占用入口并发额度，并需要持续续约。

我建议初期保留这个行为。

它能够限制单个客户在整个系统中同时持有的请求数量，防止客户无限制地向等待队列提交请求。

另外，现有入口网关采集到的 TTFT 也会包含下游 Flow Control 排队时间。后续最好单独采集 `queue_wait_ms`，以便区分排队耗时和模型自身的首 Token 生成耗时。

---

# 十五、Flow Control 能否实现 VIP 专属资源和共享资源

结合你之前设计的独立并发池与共享并发池，我认为这里还有一个很值得关注的需求。

假设有 10 张 GPU，希望：

- VIP 用户始终有一定的可用资源。
- VIP 用户空闲时，普通用户可以利用这些资源。
- VIP 用户有请求时，普通用户逐渐让出资源。
- 已经执行的普通用户请求不能被中断。

单纯使用严格优先级排队，无法完全保证 VIP 请求立即获得资源。

因为普通用户可能已经占满所有 GPU。

可以考虑下面三种模式。

## 模式一：完全共享，优先级排队

```text
               全部 10 张 GPU
                      │
         ┌────────────┼────────────┐
         ▼            ▼            ▼
        VIP          普通          离线
```

特点：

- 所有用户共享全部资源。
- VIP 优先获得下一个执行机会。
- 资源利用率较高。
- VIP 到达时可能需要等待。

## 模式二：预留部分容量

假设全池并发能力为 100。

```text
VIP      允许使用到 100
普通     允许使用到  80
离线     允许使用到  50
```

例如当前已经运行了 80 个普通请求，就停止继续下发普通请求，为 VIP 保留 20 个位置。

llm-d 开发版文档中的 `priority-holdback-policy` 提供了按优先级设置下发容量上限的相关能力。

这种模式可以减少高优先级等待时间，但可能出现预留资源空闲，需要进一步权衡。

## 模式三：物理实例池隔离

```text
10 张 GPU
    │
    ├── VIP 专属池       2 张 GPU
    │
    └── 公共推理池       8 张 GPU
            │
            ├── VIP
            ├── 普通
            └── 离线
```

VIP 可以使用专属池和公共池，普通用户只能使用公共池。

这种模式的隔离性最好，但专属 GPU 可能闲置。

| 对比项 | 完全共享 | 容量预留 | 物理隔离 |
|---|---|---|---|
| GPU 利用率 | 高 | 中高 | 取决于业务 |
| VIP 首 Token 保障 | 一般 | 较好 | 最强 |
| 配置复杂度 | 低 | 中 | 较高 |
| 是否允许共享 GPU | 是 | 是 | 部分 |
| 是否需要中断已有请求 | 否 | 否 | 否 |

我建议首先实现完全共享和优先级排队，后续根据 VIP 用户的实际 TTFT 再决定是否需要容量预留。

---

# 十六、最终建议

结合你现在的网关系统，我建议采用以下职责划分。

```text
┌──────────────────────────────────────────────┐
│                  Auth Service                │
│                                              │
│   管理 API Key、用户、服务权限、优先级        │
└──────────────────────┬───────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────┐
│                Istio Gateway                 │
│                                              │
│   API Key 认证                               │
│   API Key 独立并发、服务共享并发              │
│   Token 用量限流                             │
│   注入优先级和 Fairness ID                   │
│   用量采集                                   │
└──────────────────────┬───────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────┐
│             llm-d Flow Control               │
│                                              │
│   推理服务池总体并发控制                     │
│   VIP 优先级调度                             │
│   API Key / 客户公平调度                     │
│   有界排队                                   │
│   禁止在途驱逐                               │
└──────────────────────┬───────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────┐
│            llm-d Request Scheduler            │
│                                              │
│   实例健康状态过滤                           │
│   上下文长度过滤                             │
│   实际负载感知                               │
│   KV Cache / Prefix Cache 感知               │
│   最终实例选择                               │
└──────────────────────┬───────────────────────┘
                       │
                       ▼
                   推理服务池
```

我认为你最值得直接复用的能力有四个：

1. **InferenceObjective**，通过认证服务将 API Key 映射到业务优先级。
2. **Round Robin Fairness**，避免同一优先级下的大客户占据所有请求下发机会。
3. **Concurrency Detector**，控制进入推理服务池的总体并发。
4. **Request Scheduler**，根据真实推理实例负载选择合适的 Pod。

而在真正接入之前，最需要验证的是以下四个问题。

- 超大输入正文排队时的实际内存占用。
- 多副本 EPP 的统一调度和故障切换。
- Flow Control 主动拒绝与现有 fail-open 原则的兼容性。
- 当前 Kubernetes 1.22.17 环境对目标发行版本的兼容性。

**总体而言，llm-d Flow Control 很适合作为你现有并发限流之后的第二层推理资源调度系统。** 现有系统控制客户有权同时提交多少请求，Flow Control 控制 GPU 当前适合执行多少请求以及优先执行谁。

本次为官方文档和发布版架构调研，未修改代码，也未进行实际部署和性能验证。