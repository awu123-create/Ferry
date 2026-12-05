# Ferry

**分布式异步 HTTP 任务调度与 Webhook 可靠投递平台**

[![CI](https://github.com/awu123-create/ferry/actions/workflows/ci.yml/badge.svg)](https://github.com/awu123-create/ferry/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go)](./go.mod)
[![Architecture](https://img.shields.io/badge/Docs-Architecture-0969da)](./docs/ARCHITECTURE.md)

Ferry 是一个基于 **Go + PostgreSQL + Kafka + Redis** 构建的异步 HTTP 调度与 Webhook 投递引擎。系统将**内部微服务的立即/定时异步回调**与**面向外部商户的签名 Webhook 投递**统一在同一套 HTTP Push 内核之上：以 **PostgreSQL** 作为唯一业务真相，**Kafka** 承担削峰与消费组水平扩展，**Redis** 驱动毫秒级延迟调度，后台 `Reconciliation` 兜底恢复缓存异常丢失。

---

## 为什么构建 Ferry

单库异步队列（如 `PostgreSQL + River`）适合服务内同库入队，但跨业务线共用的异步 HTTP 与外部 Webhook 场景要求：入队走独立 HTTP 网关与事务 `Outbox`（上游不直连 Ferry 的 PG）；“时间唤醒”与“慢 HTTP 阻塞调用”解耦（Kafka 削峰 + 消费组水平扩展）；入口唯一键同步幂等、任意时刻定时触发与缓存清空后自愈（Redis ZSet 调度 + PG 游标对账）。

---

## 核心特性（均已落地）

- **双通道事务发件箱（Transactional Outbox）**：`POST /v1/tasks` 同事务写入任务与发件箱，立即任务直推 Kafka，未来预约任务独立进入延迟池；Redis 故障期间不阻塞立即投递通道。
- **任意时刻延迟调度与对账自愈**：支持未来 30 天内任意时间预约投递、指数退避重试与 `Retry-After` 冷却；采用带 `Schedule Lease` 的 Redis 延迟池转发，配合 PostgreSQL 游标对账保障缓存清空后不丢单。
- **端到端三层幂等与原始字节签名**：入口 `Idempotency Key` 防重与冲突拦截、执行期 `Execution Lock` 与复合乐观版本守卫、出站保留原始 JSON 字节计算 `HMAC-SHA256` 签名并携带固定 `X-Ferry-Task-ID`。
- **投递审计与受控死信重放**：逐次记录 `Delivery Attempt` 状态码、耗时与响应片段，支持按条件筛选与分批重放 `Dead Letter` 任务。

组件边界、数据流、状态机与故障恢复推演见 [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md)；尚未实现的演进规划见 [docs/specs/roadmap.md](./docs/specs/roadmap.md)。

---

## 快速开始

前置要求：Go 1.27、Docker Compose。

### 1. 启动依赖并执行数据库迁移

```bash
make up                        # 拉起 PostgreSQL 16、Kafka 3.9 (KRaft)、Redis 7.4
make build                     # 编译 ferry-server、ferry-worker、chaos-receiver
make migrate                   # 执行内嵌 Goose 数据库迁移
```

环境配置变量与默认值见 [.env.example](./.env.example)。

### 2. 一键运行端到端黑盒验收

```bash
make verify                    # scripts/verify.sh 端到端黑盒验收：幂等创建、签名投递、定时调度、
                               # 退避与 Retry-After 恢复、死信重放、取消互斥、FLUSHALL 对账自愈、优雅停机
```

### 3. 手动启动服务并提交任务

在不同终端分别启动（接收靶场 :8081、server :8080、worker :8082）：

```bash
./.build/chaos-receiver        # 默认监听 :8081
./.build/ferry-server          # HTTP API :8080, Metrics :2112
./.build/ferry-worker          # Probe :8082, Metrics :2113
```

注册 `Endpoint` 并提交任务：

```bash
# 1. 创建投递端点
curl -sS -X POST http://127.0.0.1:8080/v1/endpoints \
  -H "Content-Type: application/json" \
  -d '{"name":"orders-hook","target_url":"http://127.0.0.1:8081/webhook","signing_secret":"whsec_demo"}'

# 2. 提交立即或定时任务（可选传入 RFC3339 格式的 deliver_at）
curl -sS -X POST http://127.0.0.1:8080/v1/tasks \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1001" \
  -d '{"endpoint_id":"<ENDPOINT_ID>","payload":{"order_id":1001,"status":"paid"}}'
```

体验结束后停止本地容器：`make down`。

---

## 文档导航

- [系统架构蓝图 (`docs/ARCHITECTURE.md`)](./docs/ARCHITECTURE.md)：三组件职责、数据流、状态机与故障恢复路径
- [统一语言词表 (`GLOSSARY.md`)](./GLOSSARY.md)：领域核心术语定义
- [分阶段演进路线图 (`docs/specs/roadmap.md`)](./docs/specs/roadmap.md)：Milestone 3 ~ 4 待建设能力
