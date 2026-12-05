# Ferry 架构设计

> **核心铁律**：**PostgreSQL 是唯一业务真相（Source of Truth），Kafka 负责就绪流削峰与水平扩展，Redis 负责毫秒级延迟调度与执行互斥。** 表结构的唯一真源是 `migrations/*.sql`（Goose 迁移），本文不手抄 DDL；环境变量的默认值以 `internal/config/config.go` 为准，本文不复制易变数值。

---

## 一、三组件真源分工与丢数据自愈矩阵

| 组件 | 职责 | 关键结构 | 丢失能否自愈 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | 唯一业务真相：入口幂等唯一约束 `(endpoint_id, idempotency_key)`、事务 `Outbox`、状态机 CAS、逐次投递审计 `task_attempts` | `endpoints`、`tasks`、`task_attempts`、`outbox` | 不可丢失（依赖 PG WAL 持久化） |
| **Kafka** (KRaft) | 至少一次就绪流：固定按 `task_id` 哈希分区，消费组水平扩容；只提交连续完成的分区水位（手动 `CommitOffsetsSync`），绝不提交未结算消息 | Topic `ferry.tasks.ready` | 可自愈（未搬运还在 `outbox`；已搬运未完成由 Reconciler 补回延迟池后重发） |
| **Redis** | 延迟倒计时池 `ferry:delayed` (ZSet) + 调度租约 `ferry:delayed:lease` (Hash)、取消标记 `ferry:delayed:cancelled:<id>`、执行互斥 `ferry:lock:task:<id>` | 见左列键名 | **可完全自愈**：即使 `FLUSHALL` 清空内存，PG Reconciler 游标扫描在途 `PENDING`/`RETRYING` 任务并回灌延迟池，零丢单 |

### 端到端数据流

```text
[ Upstream ] --POST /v1/tasks (Idempotency-Key, EndpointID, Payload, DeliverAt?)-->
+------------------------------------------------------------+
| ferry-server (API + Relay + Forwarder + Reconciler)        |
|   PG 单事务: tasks(UNIQUE 幂等, payload=BYTEA, PENDING)      |
|             + outbox(task_id, deliver_at) --COMMIT-->      |
|             pg_notify('ferry_outbox')                      |
+------------------------------------------------------------+
   | Outbox Relay 双通道独立取数 (FOR UPDATE SKIP LOCKED)
   |   立即通道 deliver_at <= now: 直推 Kafka (acks=all 后 DELETE)
   |   延迟通道 deliver_at >  now: 原子批量 ZADD ferry:delayed + 清租约后 DELETE
   v
+---------------------------+      100ms 轮询 + 30s Schedule Lease 续租
| Kafka: ferry.tasks.ready  |<---------------------------------+
| (固定按 task_id 分区)      |                                  |
+---------------------------+                       +----------+-----------+
   |                                                | Redis: ferry:delayed  |
   v                                                | (ZSet) + lease Hash   |
+-----------------------------------------------------------+  |
| ferry-worker (Kafka Consumer)                             |  |
|   SET NX PX 抢 Execution Lock -> 早到拦截/终态跳过         |  |
|   -> 出站 HTTP (原始 BYTEA + HMAC-SHA256 签名头)           |  |
|   -> 单事务写 task_attempts + 乐观 CAS 流转状态           |  |
|   -> RETRYING 持锁复用同截止时间写延迟池 -> 放锁 -> Ack    |  |
+-----------------------------------------------------------+  |
   |                                                          |
   v                                                     (60s 游标对账兜底)
[ Target Webhook / Internal HTTP Service ]  <--- Reconciler 旁路协程回灌丢失调度 ---+
```

---

## 二、持久化五态状态机与跨组件并发围栏

### 2.1 状态迁移条件

```text
[PENDING] --2xx--> [SUCCEEDED]（终态）
    | 不可重试 4xx / 非标准状态码 / attempt 耗尽 / 超 deadline_at / Endpoint 禁用 --> [DEAD_LETTER]（终态，允许受控重放）
    | 可重试故障（超时/网络/408/429/5xx，未超上限与截止）--> [RETRYING] --到期经 ZSet 回灌再次执行-->
    | POST /cancel 且抢占到 Execution Lock --> [CANCELLED]（终态）
[DEAD_LETTER] --受控重放（attempt=0, replay_count+1，重置 deadline_at）--> [PENDING]
```

错误码事实（勿混写）：非标准状态码（<200 或 >=600）在 `task_attempts.error_kind` 记为 `HTTP_UNEXPECTED`，在 `tasks.last_error` 记为 `UNEXPECTED_HTTP_STATUS`；其余死信原因常量如 `MAX_ATTEMPTS_EXHAUSTED`、`TTL_EXPIRED`、`NON_RETRYABLE_4XX`、`ENDPOINT_DISABLED`。

### 2.2 并发围栏契约

- **状态机乐观 CAS**：所有状态流转带复合条件 `WHERE id = $1 AND replay_count = $2 AND attempt = $3 AND status IN (...)`，重放会推进 `replay_count`，旧轮次的迟到写入不会覆盖新轮次。
- **统一锁预算**：持锁链路（抢锁、出站 HTTP、结算、写延迟池、放锁）共享一个严格小于锁租期的截止时间（`lockDeadline = epTimeout + 0.75 * LockGrace`）；预算耗尽即放弃出站，锁靠 TTL 自然过期，绝不让多步独立超时叠加越过租期。
- **停机排空**：`SIGTERM` 后 Worker 停止拉取新消息并等待在途协程排空；超时后 `drainCtx` 取消经 `httpCtx` 立即打断慢 HTTP，但内部结算用 `WithoutCancel` 的 `lockCtx` 完整落库审计、排入延迟池、放锁并提交位移。
- **结算报错先放锁再 Ack**：运行期偶发 PG/Redis 报错时先释放锁再 `Ack`，保证 `offsetTracker` 队头连续水位推进、不冻死分区提交；该任务由 Reconciler 兜底补回。仅停机排空取消下的报错不 Ack，保留位移交 Kafka Rebalance 重投。
- **取消与重放互斥**：取消方先 `SET NX` 抢占 `Execution Lock`（抢不到说明在投递中，返回 `409`），PG 取消事务内同事务 `DELETE FROM outbox WHERE task_id = $1`（与在途 Relay 行锁串行），提交后清理延迟池成员与租约、写入取消标记并放锁。单条重放用阻塞 `FOR UPDATE` 行锁串行化并发重放（恰好一个成功、其余 `409 TASK_NOT_REPLAYABLE`），并对 `endpoints` 加 `FOR SHARE` 感知并发禁用；批量重放用 `FOR UPDATE OF tasks SKIP LOCKED` 按 `completed_at ASC` 先进死信先重放，仅对仍启用端点的任务执行更新与发件箱写入。
- **执行锁防双发**：至少一次投递语义下 Kafka 可能重复分发，Worker 以带 TTL 的 `Execution Lock`（持有人 token 核对释放）保证同一 `Task` 单次投递周期只有一个执行者；争用方先查 PG 终态，活跃任务经 Lua 校验取消标记后写保底唤醒点再 Ack。

---

## 三、核心 Why Not（选型否决原因）

**为何不在 PG 持久化 `RUNNING` 中间态**：每次投递将产生进入/退出两次 `UPDATE`，热路径行锁竞争与 MVCC 死元组膨胀翻倍。运行期排他权由带 TTL 的 Redis `Execution Lock` 与 PG `(replay_count, attempt)` 乐观版本 CAS 保障；进程崩溃后锁自然过期，任务仍处于 `PENDING`/`RETRYING`，由 Reconciler 补回。

**为何载荷使用 `BYTEA` 而非 `JSONB`**：`JSONB` 会重排键序与空白，同一载荷两次入库后字节不再一致，破坏入口幂等摘要（`request_sha256` 入站意图指纹）与出站 `HMAC-SHA256` 原始字节签名的一致性。`BYTEA` 原样保存经校验的原始 JSON 字节，哈希与签名 100% 保真。

**为何不建 Kafka 多级固定延迟重试 Topic**：固定延迟层级无法支持未来 30 天内任意 `deliver_at` 时刻、动态 `Retry-After` 冷却与取消清理；为每个延迟档位建 Topic 会成倍增加分区与运维面。故采用 Redis ZSet（score = 触发毫秒）+ 30s 调度租约池，PG Reconciler 游标对账兜底。

**为何维持“发送后单事务写库”而非发送前预写 `IN_FLIGHT`**：预写让热路径每次投递 PG 写 IOPS 翻倍。极低频的“下游已收但 PG 结算失败/进程崩溃”窗口遵循 At-Least-Once 契约，由 Reconciler 或 Rebalance 补发；下游凭固定 `X-Ferry-Task-ID` 幂等去重，业务结果仍为精确一次。

---

## 四、故障恢复路径与已知瓶颈

| 故障场景 | 直接后果 | 自愈路径 |
| :--- | :--- | :--- |
| Relay 宕机，outbox 未推 Kafka | 任务已 `202` 但就绪流无消息 | `outbox` 与 `tasks` 同事务提交；重启后 Relay 经 `FOR UPDATE SKIP LOCKED` 捞起补推 |
| Redis 断连 | 延迟通道不可用 | 立即通道不碰 Redis 照常直推；延迟通道独立退避不堵队头；`/readyz` 仅以 PG 与停机排空态摘流 |
| Redis `FLUSHALL` 清空 | ZSet 倒计时全部蒸发 | Reconciler 游标扫完超期在途任务，`ZADD NX` 批量回灌延迟池，零丢单 |
| Worker `kill -9` 强杀 | 旧锁未过期、Offset 未提交 | 重平衡后遇未过期旧锁先查 PG 终态，活跃任务写保底唤醒点再 Ack；锁过期后无缝续接 |
| 下游已处理成功但回包断网 | Ferry 判定超时并重投 | At-Least-Once 契约：每次投递携带同一 `X-Ferry-Task-ID`，下游幂等去重 |
| Worker 收到 `SIGTERM` | 在途请求被腰斩、Offset 提交乱序 | `/readyz` 置 503 摘流并停止 Poll；排空在途协程完整落库后仅提交连续 Offset；超时由 `drainCtx` 打断慢 HTTP 但结算照常完成 |
| 停机中结算自身报错 | 消息未 Ack | 不 Ack 保留位移，交 Kafka Rebalance 重投；旧锁到期自动释放 |

### Reconciler 游标对账机制

旁路协程（默认 60s，可环境变量加速）按 `(next_run_at, id)` 游标翻页排空超期在途行，逐条以单只读原子 Lua 读取 ZSet 分数、租约与执行锁，消除并发 Claim/Ack 插队下的撕裂读：

- 仍在 ZSet 且排期晚于 PG：无活跃租约与执行锁时才把 PG `next_run_at` 向后对齐（不覆盖池中分数）；
- 池中排期越过 `DeadlineAt`：按 `max(redis_now, ceil_ms(deadline))` 收拢——截止已过立即唤醒转死信，未到则收拢到到期点，绝不提前误发；
- 已丢失且无锁：`ZADD NX` 按当前时间补回延迟池（取消标记与活跃锁均拦截），交 Forwarder 转发。

其余边界与瓶颈预判：

- **双向截止**：入站 `deliver_at` 限制在 `now + 30d` 内；每条任务记录 `deadline_at`（默认 `max(next_run_at, now) + 2h`，环境变量可配），重试排期或对账顺延一旦越过即转 `DEAD_LETTER`（`TTL_EXPIRED`），调度环路数学上有界。
- **退避策略**：指数退避 + 双封顶随机抖动（防同批失败任务扎堆重试）；`429/503` 携带的合法单值 `Retry-After` 封顶后优先于指数退避。具体参数以 `internal/config/config.go` 与 `internal/domain/backoff.go` 为准。
- **10x 流量瓶颈预判**：① PG 单库写 IOPS（`task_attempts` 流水可改批量 `COPY` 或分区）；② Redis 单实例 ZSet 大 Key（可按 `hash(task_id)` 分片）；③ 单 Topic 分区并发度上限（扩分区配合 Worker 水平扩缩）。
- **模块分层边界**：零透传原则——不设浅 `internal/service` 层，`api`、`scheduler`、`worker` 直接消费 `domain` 与消费方窄接口；`gorm` PO 私有化于 `internal/infra/pg`，事务与发件箱细节隐藏在仓储切口后；依赖方向由 `.golangci.yml` `depguard` 白名单硬性拦截。

---

## 五、工程化门禁

具体规则以配置文件为唯一真相源：`Makefile`（fmt / lint / test / build / verify 入口）、`.golangci.yml`（depguard 分层白名单、Go 1.27 `encoding/json/v2` 门禁）、`.pre-commit-config.yaml`（文件卫生、shellcheck、gofmt、lint、短单测）、`.github/workflows/ci.yml`（Lint, Test & Build 与真容器 Integration Tests 两个 Job，含 Fuzz 冒烟与 `make verify` 黑盒验收）。
