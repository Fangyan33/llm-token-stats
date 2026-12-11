# 固定测试配额

在能够解析、访问集群 Service 的环境中运行（依赖 Bash、curl 7.76+、sha256sum）：

```bash
bash scripts/counter-service-client/create-quotas.sh
```

Counter Service 地址默认为 `rate-limiter-counter-service.metering.svc.cluster.local:8080`。
规则对应 `default/vllm-mock:80`，测试密钥为 `key001`，用户为 `alice`。

- Token：每个用户每天独享 1000000 tokens，按北京时间切日；规则绑定 Service 和密钥摘要，不绑定单个用户或端口。
- 并发：共享池 10 个槽，key001 独立池 2 个槽。独立池额度之外还能使用可用的共享槽，并发额度不按 user-id 划分。
- 脚本最后查询 Token 规则、alice 用量及 key001 并发规则。

两套 PUT 都会完整替换同一身份的规则，无需 ETag。三次写入并非事务，中途失败时此前成功的写入仍保留。

业务请求携带 `Authorization: Bearer key001` 和 `user-id: alice`。配额生效还要求网关启用对应限流功能、请求 Host 命中插件配置，并实际路由到上述 Service。

## 按时段配置

```bash
bash scripts/counter-service-client/create-period-quotas.sh
```

沿用相同 Service、密钥和用户，时段按北京时间每天重复，包含开始时间、不包含结束时间。

| 时段 | 每用户 Token 额度 | 共享并发槽 | key001 独立并发槽 |
| --- | ---: | ---: | ---: |
| 09:00–18:00 | 1000000 | 10 | 2 |
| 18:00–次日 09:00 | 2000000 | 4 | 1 |

Token 额度按各窗口独立计数，不是每个请求的上限。
两个脚本操作相同的规则，重复执行会覆盖之前的时段配置，不会清除已有 Token 累计用量。

可用环境变量覆盖地址，例如 `BASE_URL=http://localhost:8080 bash scripts/counter-service-client/create-quotas.sh`。管理请求使用 SHA-256 摘要；共享并发池显式使用空字符串摘要，Token 规则使用非空密钥摘要且不带端口。脚本最后还查询两个并发池的槽位占用。

如需重置 alice 的累计用量，向 `POST /token-quota/reset` 发送包含 `service`、`api_key_hash`、`user_id` 的 JSON；省略 `user_id` 会清除规则下全部用户的累计值。重置后旧请求迟到的用量仍会扣减。
