# Ferry 分阶段演进路线图（Milestone 1 ~ 4）

> **本文件描述分阶段未来演进规划，非现行代码事实；现行实现以源码、`migrations/` 与 [docs/ARCHITECTURE.md](../ARCHITECTURE.md) 为准。**
>
> 规划边界：本文件位于 `docs/specs/`，仅作为里程碑排序与验收边界的规划上下文，**不构成自动创建 GitHub Issue 的授权**，也不在文件内镜像活工单状态（见 [docs/agents/issue-tracker.md](../agents/issue-tracker.md)）。

本路线图遵循 **“每个 Milestone 独立可编译、可运行、可自动化验收，数据库迁移随生产调用方按需增量演进，核心后端与可观测先于控制台”** 的交付原则。

---

## 一、服务端口矩阵

- `ferry-server`（API + Outbox Relay + Delayed Forwarder + PG Reconciler）：REST API `:8080`、Prometheus `/metrics` `:2112`
- `ferry-worker`（Kafka 投递 Worker，支持多实例部署）：健康探针 `/readyz` `:8082`、Prometheus `/metrics` `:2113`
- `chaos-receiver`（内置混沌下游靶场）：`:8081`
- 基础设施容器：PostgreSQL `:5432`、Kafka (KRaft) `:9092`、Redis `:6379`
- 待建：`ferry-bench` 并发发压器（M3，本地 CLI 无固定端口）、`web/` 静态控制台（M4，仅消费 `/v1/*` REST API）

---

## 二、已交付能力基线（Milestone 1 + 2）

M1 与 M2 已合入 `main`，端到端黑盒验收统一由 `scripts/verify.sh`（`make verify`）覆盖，无需按里程碑分段验收。

**M1 最小可靠立即直投闭环**：

- `Endpoint` 创建/管理（`POST/GET/PATCH /v1/endpoints`）；
- 原始字节保真幂等创建（`UNIQUE(endpoint_id, idempotency_key)` + 入站意图指纹拦截同键异载荷冲突）；
- 事务 Outbox 立即通道直推 Kafka（固定 `task_id` 分区键，`acks=all` 确认后物理删除）；
- Redis `Execution Lock` 防重与 `POST /cancel` 抢锁互斥（在途返回 `409`）；
- `HMAC-SHA256` 原始字节签名直投、不可重试 4xx 直入死信、逐次投递审计；
- `SIGTERM` 优雅停机排空（在途请求完整落库后才退出）。

**M2 时间调度与灾难自愈**：

- 任意未来 `deliver_at`（30 天内）定时投递，到期前保持 `PENDING`；
- 默认 6 次指数退避重试（随机抖动防扎堆）；`429/503` 单值 `Retry-After` 冷却优先于指数退避；
- 30s `Schedule Lease` 延迟池转发与比对分数条件 `ZREM`，防捞出崩溃丢单；
- Redis `FLUSHALL` 后 PG Reconciler 游标扫描回灌延迟池，零丢单；
- 单条 `POST /v1/tasks/{id}/replay` 与分批 `POST /v1/dlq/replay` 死信重放（`FOR UPDATE SKIP LOCKED` 先进死信先重放）。

---

## 三、Milestone 3：Endpoint 三维流控、可观测闭环与混沌压测（待建设）

- **独立可交付目标**：交付生产级目标隔离保护与可量化压测监控——基于 Redis `TIME` 的熔断器（含半开探测超时）、`1/QPS` 虚拟排号令牌桶、防泄漏并发槽位与对称 `CompleteDelivery` 结算、Worker `Endpoint` 本地短缓存、Redis 断连 Fail-Safe 背压暂停、全套 Prometheus/Grafana 看板与多场景混沌压测脚本。
- **规划范围**：
  - `internal/infra/redis`（`admit_endpoint.lua` + `complete_delivery.lua`）+ `internal/worker`：`AdmitOrDefer` 原子准入与按 `1/QPS` 虚拟排号摊平顺延、`CompleteDelivery` 对称归还槽位并更新熔断/`429` 冷却；Worker 检测 Redis 断连自动暂停拉取 Kafka 并通过 `Ready()` 置 `/readyz = 503`；
  - `migrations/` 增量迁移：补充 M3 才开始读写的流控配额列（`endpoints` 表已预留 `rate_limit_qps`、`max_concurrency`、`circuit_threshold`， enforcement 随本阶段落地）；
  - `internal/metrics` + `deploy/prometheus.yml` + `deploy/grafana/dashboards/ferry.json`：Outbox 积压、ZSet 深度、Kafka Lag、各 Endpoint 吞吐与耗时分布（P50/P95/P99）、限流顺延数与熔断状态变更；
  - `cmd/chaos-receiver` 完整混沌模式 + `cmd/ferry-bench` 并发发压器。
- **验收边界**：
  1. 同时压测健康 `Endpoint-A`（高 QPS、快响应）与故障 `Endpoint-B`（慢响应 + 100% `500`）；
  2. 验证 `Endpoint-B` 触发熔断 `OPEN`，Worker 协程不被占满；
  3. 验证 `Endpoint-A` 的 P99 投递延迟不受拖累，超额流量按 `rate_limit_qps` 平滑顺延；
  4. 校验 `:2112/metrics` 与 `:2113/metrics` 核心指标非零输出，Grafana 看板正常拉取。

---

## 四、Milestone 4：极简只读监控与死信重放控制台（待建设）

- **独立可交付目标**：在不侵入后端核心代码的独立目录 `web/` 内，仅消费冻结后的 `/v1/*` REST API 构建极简静态控制台，覆盖 4 个视图：
  1. **系统总览**：各状态任务统计与核心 `Endpoint` 健康度摘要；
  2. **Endpoint 管理**：查看/编辑 `rate_limit_qps`、`max_concurrency`、`circuit_threshold`、`timeout_ms`；
  3. **任务与流水时间线**：按 `status` / `endpoint_id` 检索任务，展开 `task_attempts` 逐次耗时、HTTP 状态码与响应片段；
  4. **死信队列批量重放**：勾选或按时间窗筛选 `DEAD_LETTER`，触发 `POST /v1/dlq/replay` 查看重放进度。
- **验收边界**：启动服务端与静态控制台，验证：
  1. 页面可达且仅消费 `/v1/*` REST API（不侵入后端核心代码）；
  2. 系统总览、Endpoint 管理、任务与流水时间线、死信批量重放四个视图接口联调闭环。
