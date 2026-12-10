# LLM Token Stats

采集 Istio 网关入口的模型调用和服务端上报用量，保存请求明细并在 Doris 生成日/月汇总。业务请求直接转发到模型服务，采集通过有界旁路进行，采集故障时业务继续转发。未知用量保留 `null/unknown`。

默认不读取请求正文。开启有界采集并配置字段选择器后，选中的字段可随开始事件持久化。插件透传业务正文。具体规则见[请求采集规格](docs/spec/request-collection.md)。

已提供采集、Doris 汇总以及可选的 Service 端口并发限流。[按用户的 token 配额](docs/spec/user-token-quota.md)、[独立 Auth 服务](docs/spec/api-key-auth.md)及[计费与对账平台](docs/spec/token-metering-platform.md)处于设计阶段。

## 架构与组件职责

```mermaid
flowchart LR
    Client[调用方] --> Gateway[Istio / Envoy 网关]
    Gateway --> Model[模型入口服务 A]
    Auth[现有鉴权服务 ext_authz] -. 访问判定 .-> Gateway
    Gateway --- Wasm[网关内 Wasm 插件]
    Gateway -. 加载时 HTTP 下载 Wasm .-> Observer
    Wasm -. 有界 gRPC 观察流 .-> Observer
    Observer --> Spool[本副本 PVC 上的 SQLite]
    Spool -->|离线包默认：Observer 直写| Doris
    Spool -->|可选：Observer 原生 Producer| Kafka
    Kafka --> Consumer
    Consumer -->|Stream Load / SQL 确认可见性| Doris
```


完整行为及容量目标见[网关采集规格](docs/spec/gateway-collection.md)。

## 本地开发与测试

仓库使用 Go 1.25.0、TinyGo 0.40.1 和 Python 3.10+。联调需要 Docker，隔离 E2E 环境见[Kubernetes 测试手册](docs/kubernetes-collection-test.md)。

```sh
make build wasm
make test
make local-up
python3 scripts/local_collection.py stop
```

网关改动执行 `make wasm`，并以 `kind-kind` 选择相关 E2E。用 `python3 scripts/k8s_collection.py test --list-tests` 查看可执行用例和专项组。汇总变更另执行需要 Doris 的 `make summary-test`。 [测试用例清单](docs/e2e-test-catalog.md)

## 构建与部署

- `make package` 生成离线包，默认 Doris 直写，包含并发限流和 Kafka 的可选清单。 [打包参数、发布及源码部署](docs/deployment.md)
- 解压后按包内 README 部署，再验证 Wasm 激活和实际事件入库。 [离线包部署手册](docs/offline-deployment.md)
- 生产上线前按实际基础设施、版本、故障场景和容量要求完成验收。 [生产验收清单](docs/production-acceptance.md)

## 文档导航

- [功能规格](docs/spec/README.md)与[实现计划](docs/spec/plan/README.md)
- [组件运行、配置和排障](docs/collection-components.md)及[Doris 汇总调度与恢复](docs/doris-summary-coordination.md)
- [Kafka 应用接入](docs/kafka-event-integration-guide.md)、[Doris 表与字段](docs/doris-database-schema.md)及[Doris 部署](deploy/doris/README.md)
- [并发限流组件](components/rate-limiter/README.md)、[容量测试](docs/collection-capacity-test.md)、[验证记录](docs/verification/README.md)与[历史设计](docs/archive/README.md)
