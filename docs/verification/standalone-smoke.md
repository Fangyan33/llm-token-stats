# 独立 Envoy 冒烟测试验证记录

2026-12-18 在 kind-kind（Kubernetes 1.22.17）运行。命令和注意事项见[测试手册](../testing-guide.md#独立-envoy-部署后冒烟测试)。使用 Helm 3.19.0，仓库 Chart 0.6.0，Envoy 和 Counter Service 镜像标签 fe651c68f0db，Observer 标签 d52290eecdd5-common，EPP v1.1.0。参考池来自本次新建的 Helm 双池环境。模型和认证由模拟服务提供，使用真实 Envoy、Wasm、EPP、Redis 和 Doris。

## 已部署池

- 指定池 A，启用两种限流测试并严格执行 basic、forward、collection、concurrency、token 和 discovery。15 项通过。并发拒绝校验了跨副本 429 和响应信息，同时验证独立池借用共享槽、释放和恢复。Doris 通过本地端口转发和 DSN 查询。报告目录为 `dist/smoke/ca80c783fc954776a590d9e93758bfff`。
- 单独预置禁用的多时段共享规则并核对回读。正常结束、SIGTERM 主动恢复、SIGKILL 后执行恢复命令均恢复原规则，记录在 `dist/e2e/check-restore.log`。SIGKILL 可能遗留 kubectl 端口转发进程，本次已清理。
- 默认只读检查使用额外的 Service 端口转发 URL，8 项通过，认证未开启及两项写规则拒绝检查标为 N/A。真实入口的 DNS、TLS、真实模型输出和生产策略未验证。单模型池无法判断选址分布，路由检查标为 SKIP。

## 完整隔离池

`dist/smoke/72edd89dd429403980cc02b625efb2c0` 记录了 33 项通过和 1 项失败。普通和流式转发、Doris 采集、独立与共享并发、超过初始租期的续约、跨池隔离、Token 扣费与拒绝、认证、EDS 和健康检查、六种路由策略均通过。EPP、Redis、Doris、Observer、Counter Service 和 Wasm 加载故障分别验证了业务转发，恢复后检查正常限流拒绝与事件入库。Doris 故障使用临时摘除 Service 端点，未模拟数据损坏。

排队检查预期五个请求，原断言只关联到四个出队事件。改为每次入队即按身份保存请求 ID，按这五个 ID 关联实际出队顺序。保留同级身份轮询、同身份 FIFO、等级优先、队满与超时回退断言。

修复后用 `GROUPS=queue` 在新的隔离环境中定向复测通过。五个请求以 L1、M1、A1、A2、B1 的顺序入队，以 A1、B1、A2、M1、L1 的顺序出队。报告为 `dist/smoke/fa6014d56f7f4059bf0490b66ee3b5cc/report.md`。修复后没有重新运行全部组。

## 回归

- `make test` 通过，包含 159 项 Python 测试及 Go 模块测试。
- 独立发行包回归首次遇到默认 ServiceAccount 尚未就绪，增加就绪等待后，`make k8s-test-standalone PACKAGE_DIR=dist/eds-final` 的 19 个用例全部通过。Helm 双池回归 7 个用例全部通过。对应日志为 `dist/e2e/smoke-regression2.log` 和 `dist/e2e/smoke-helm-regression.log`。
- 并行启动两个 Doris 时出现过主机 inotify 实例不足。释放本次测试用完的资源后，隔离池按先初始化 Doris、再安装网关的顺序验证。
