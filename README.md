# LLM Token Stats · 基于 Istio 的 AI 网关

LLM Token Stats 是一套基于 Istio 和 Envoy 的 AI 网关。网关通过 Istio 路由将模型请求转发到业务 Service，通过 Wasm 插件执行并发限流和用量采集。

| 能力 | 当前状态 |
| --- | --- |
| Service 端口并发限流 | 已实现，可按 Service、端口和 API Key 配置并发额度。Counter Service 通过 Redis 管理共享池、独立池和租约。 [并发限流规格](docs/spec/service-concurrency-pools.md) |
| Token 用量限流 | 已实现按路由选中的上游 Service、API Key 摘要、用户和时段控制用量，支持管理查询及用量重置。Observer 仅实时扣减，失败时可能漏扣。生产验收独立进行。 [Token 配额规格](docs/spec/user-token-quota.md) |
| 模型调用与用量采集 | 已实现。有界异步旁路采集调用和服务端上报用量，写入 Doris 生成小时、日、月汇总。未知用量保留为 `null/unknown`。 [网关采集规格](docs/spec/gateway-collection.md) |

[独立 Auth 服务](docs/spec/api-key-auth.md)和[计费与对账平台](docs/spec/token-metering-platform.md)也处于设计阶段。

## 架构与组件职责

```mermaid
flowchart LR
    Client[调用方] --> Gateway[Istio / Envoy 网关]
    Gateway --> Model[模型 Service]
    Auth[现有 ext_authz 鉴权服务] -. 访问判定 .-> Gateway
    Gateway --- Limiter[并发限流 Wasm]
    Gateway --- Collector[采集 Wasm]
    Limiter -->|申请、续约和释放租约| Counter[Counter Service]
    Counter --> Redis
    Collector -. 有界 gRPC 观察流 .-> Observer
    Observer --> Spool[本副本 SQLite]
    Spool -->|离线包默认直写| Doris
    Spool -->|可选 Kafka 输出| Kafka
    Kafka --> Consumer
    Consumer -->|Stream Load / SQL 确认可见性| Doris
```

Istio 模式的 Observer 使用 PVC。[独立 Envoy 推理池](helm/standalone-envoy/README.md)使用 Pod 级 emptyDir，Pod 重建时未投递的数据会丢失。

采集故障时业务继续转发。默认不读取请求正文，开启有界采集和字段选择后，选中的字段可随开始事件持久化。 [请求采集规格](docs/spec/request-collection.md)

## 本地开发与测试

仓库使用 Go 1.25.0、TinyGo 0.40.1 和 Python 3.10+。联调需要 Docker，隔离 E2E 环境见[AI 网关测试用例指南](docs/testing-guide.md)。

```sh
make build wasm
make test
make local-up
python3 scripts/local_collection.py stop
```

网关改动执行 `make wasm`，并在 `kind-kind` 运行相关 E2E。用 `python3 scripts/k8s_collection.py test --list-tests` 查看采集用例和专项组，双插件联调选择 `coexistence`，独立并发限流执行 `make k8s-test-rate-limiter`。汇总变更另执行需要 Doris 的 `make summary-test`。 [测试用例清单](docs/testing-guide.md#go-集成用例)

## 构建与部署

- `make package` 默认生成[独立 Envoy 部署包](docs/standalone-deployment.md)，通过 ConfigMap 热更新不同端口的 Pod 和外部 HTTP 服务，按需配置健康探针，无需 Istio。打包需 Helm 3 和 PyYAML，输出含两个 Helm Chart 及认证模拟器镜像。Helm 推理池常驻单副本 llm-d-router。追加 `PACKAGE_ARGS='--enable-epp'` 可将 EPP 镜像归档并在原生清单中启用 EPP。
- `make package DEPLOY_MODE=istio` 生成 Istio 离线包，默认 Doris 直写，按部署顺序提供 `00_nstruction/`、`01_application/` 和 `03_envoyfilter/`，Kafka 与 Consumer 位于 `options/kafka/`，配额示例位于 `scripts/counter-service-client/`。 [打包参数、发布及源码部署](docs/deployment.md)
- 解压后按包内 README 部署，再按启用的能力验证 Wasm 激活、业务转发、限流策略和事件入库。 [离线包部署手册](docs/offline-deployment.md)
- 生产上线前按实际基础设施、版本、故障场景和容量要求完成验收。 [生产验收清单](docs/production-acceptance.md)

## 文档导航

- [功能规格](docs/spec/README.md)与[实现计划](docs/spec/plan/README.md)
- [组件运行、配置和排障](docs/collection-components.md)及[Doris 汇总调度与恢复](docs/doris-summary-coordination.md)
- [Kafka 应用接入](docs/kafka-event-integration-guide.md)、[Doris 表与字段](docs/doris-database-schema.md)及[Doris 部署](deploy/doris/README.md)
- [并发限流组件](docs/rate-limiter.md)、[验证记录](docs/verification/README.md)与[历史设计](docs/archive/README.md)
