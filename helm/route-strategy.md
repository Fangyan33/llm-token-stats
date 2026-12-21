 ## 三、路由策略

  ### 1. RR 轮询

  routing:
    strategy: round_robin

  使用 Envoy 原生 ROUND_ROBIN，使用 EDS 发现模型实例。每池常驻一个 EPP，原生策略在关闭排队时跳过调用。

  ### 2. 真实运行请求数感知

  routing:
    strategy: running_requests

  EPP 从模型 /metrics 获取 vllm:num_requests_running，使用 running-requests-size-scorer 评分，优先选择实际运行请求数较少的实例。

  统计范围包含其他入口发送给模型的请求。同分实例轮询。

  ### 3. 输入上下文长度感知

  routing:
    strategy: context_length

  模型 Pod 通过标签声明适合处理的输入 Token 范围。

  # 短上下文实例
  labels:
    sfe-inference-pool: deepseek
    llm-d.ai/context-length-range: "0-8192"

  # 长上下文实例
  labels:
    sfe-inference-pool: deepseek
    llm-d.ai/context-length-range: "8193-131072"

  使用现有 EPP 的 context-length-aware 插件估算输入 Token 数并进行范围过滤和评分。无范围标签的实例保留为通用候选实例。

  ### 4. API Key 优先级排队

  排队功能独立于实例选择策略，可与任意路由策略组合。

  routing:
    strategy: round_robin

    priority_queue:
      enabled: true
      priorities:
        high: 100
        middle: 0
        low: -10

  启用认证时，网关清除客户端调度头，按外部服务返回的 inference_tier 和 Key 摘要注入以下请求头。关闭认证时由可信入口负责覆盖。

   请求头                           含义
  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━
   x-inference-tier                 API Key 对应的等级
  ───────────────────────────────  ────────────────────
   x-llm-d-inference-fairness-id    API Key 脱敏身份

  使用 EPP v1.1.0 内置的 qos-contract、Flow Control 和 utilization-detector 实现。

  • 每个推理池使用单活 EPP，多个 Envoy 副本共享同一队列。
  • 根据模型等待请求数和 KV Cache 使用率判断池的繁忙程度，由 EPP 根据饱和度控制下发。
  • 优先级数值越大越先出队，同等级不同 Key 之间轮询，同 Key 内先进先出。
  • 缺少有效等级时使用 middle，缺少脱敏身份时使用公共身份。
  • 不抢占正在运行的请求，不中断 SSE。
  • 调度请求仅携带可信等级和脱敏身份，不向 EPP 传递明文 API Key，不向模型透传调度控制头。
  • 队列满、等待超时或 EPP 故障时，回退至池内正常转发。

  ### 5. KV Cache 利用率感知

  routing:
    strategy: kv_cache

  EPP 从模型推理端口的 /metrics 读取 vllm:kv_cache_usage_perc，使用 kv-cache-utilization-scorer 按 1 减去利用率评分。利用率越低，得分越高，同分轮询。该策略可独立启用，排队阈值 kv_cache_threshold 不参与选址评分。

  ### 6. 等待请求数感知

  routing:
    strategy: waiting_requests

  queue-scorer 根据模型 vllm:num_requests_waiting 优先选择等待队列较短的实例。可与网关优先级排队分别开启。

  ### 7. 混合加权策略

  routing:
    strategy: weighted

    weights:
      running_requests: 4
      context_length: 8
      kv_cache: 2

    priority_queue:
      enabled: true

  先进行优先级排队，再对候选模型实例进行加权评分。

  综合得分 = 运行请求数得分 × 4
           + 上下文匹配得分 × 8
           + KV Cache 得分 × 2

  waiting_requests 和 kv_cache 权重可选，取值为 1 到 100 的整数，省略时只使用原有两项评分。

  使用 EPP 原生评分机制，选择综合得分最高的实例，同分轮询。权重只表示相对重要程度，无需合计为 100。

   策略                实例选择依据              支持优先级排队
  ━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━
   least_request       本地活跃请求数            是
   waiting_requests    模型等待请求数            是
   round_robin         轮询                      是
  ──────────────────  ────────────────────────  ────────────────
   running_requests    实际运行请求数            是
  ──────────────────  ────────────────────────  ────────────────
   context_length      输入 Token 长度           是
  ──────────────────  ────────────────────────  ────────────────
   kv_cache            KV Cache 利用率          是
  ──────────────────  ────────────────────────  ────────────────
   weighted            多项得分加权              是

  开启排队的轮询模式由 EPP 负责排队，出队后继续使用轮询选址。

  ## 四、故障放行与配置约束

  • 保留双 Wasm 的 ECDS 独立加载、Lua 透传默认配置、fail_open 和 nack_on_code_cache_miss。
  • Observer 使用外部 gRPC 服务，Counter Service 使用外部 HTTP 服务。依赖不可用时继续业务转发，保留正常限流策略拒绝。
  • 沿用现有 Envoy 内部选址子请求机制，业务请求及 SSE 响应始终由 Envoy 直接与模型通信。
  • 保留现有 8 MiB 调度正文上限和支持的四个推理接口。超大、压缩、无法确定长度及不适合调度的请求直接走池内负载均衡。
  • 启用排队时，Lua 调度超时为最大等待时间加 2 秒，gRPC 和 ext_proc 上限覆盖最大允许配置。
  • EPP 返回错误、目标无效或超时时回退至池内原生策略，确保业务请求最多下发一次。优先级仅对正常排队的请求生效。
  • 使用 values.schema.json 和模板校验非法策略、端口、权重、队列阈值、等级冲突和可能选中网关自身的标签。
  • 策略与权重分别通过文件 RDS 和 EPP --watch-config-file 热更新。优先级队列开关仅滚动 EPP，过渡期两个实例不共享排队状态。