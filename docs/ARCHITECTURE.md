# Ferry 架构设计蓝图（Architecture Blueprint）

> **定位**：基于 **Go + PostgreSQL + Kafka + Redis** 构建的分布式异步 HTTP 任务调度与 Webhook 可靠投递平台。  
> **核心铁律**：**PostgreSQL 是唯一业务真相（Source of Truth），Kafka 负责高吞吐削峰流转，Redis 负责毫秒级时间调度与目标级流控加速。**

---

## 一、项目定位与演进背景（从同库异步队列演进至独立调度平台）

在常规业务服务内部，同库异步队列（如 **PostgreSQL + River**）架构非常干净：控制面与业务表在同一个数据库事务内写入任务，后台 Worker 轮询 PostgreSQL 领取任务，等待外部结果时通过推迟重调度重试，并发度在启动配置中静态固定。

但当异步调度能力需要独立演进为跨业务线共用的**通用异步 HTTP 任务调度与外部 Webhook 投递平台（Ferry）**时，单库 PG 队列会撞上三道物理瓶颈：

1. **跨业务线事务解耦**：不同上游微服务不可能直连 Ferry 的 PostgreSQL 去调同库入队，必须演进为独立 HTTP 网关 + 入口幂等约束 + 事务 Outbox 模式；
2. **调度与慢速派发解耦及水平扩缩容瓶颈**：单库轮询队列将“时间唤醒”与“慢 HTTP 阻塞调用”绑在同一层，既难以做分区级暂停背压，也限制了多实例消费吞吐——引入 **Kafka** 承接发件箱/延迟池与 Worker 之间的异步解耦削峰、多副本消费组水平扩展以及 Redis 故障时的分区级 `Pause` 背压阀门；
3. **不可信慢下游队头阻塞与高频流控落库写放大**：外部商户 Webhook 与内部慢接口的吞吐能力、健康度差异极大（有的承受 500 QPS，有的 20 QPS 即雪崩，有的 10 秒超时挂死），若将高频限流顺延（Deferral）、熔断计数与倒计时排期直接频繁 `UPDATE` 落回 PostgreSQL，会引发严重的行锁竞争与 MVCC 死元组膨胀——引入 **Redis** 承担 Endpoint 级动态限流、带超时并发槽位、自动熔断与毫秒级延迟调度，把海量无损顺延与流控状态变更全部消纳在内存层。

同时，Ferry 延续了单库事务队列最核心的可靠性工程哲学：**领域表是唯一真相，队列只是调度载荷**——即使 Kafka 重复投递或 Redis 内存全部丢失，系统依然能以 PostgreSQL `tasks` 表为准自愈恢复，不丢单、不重复乱改终态。

---

## 二、工业界与开源方案对标（Benchmark & Trade-offs）

| 对标方案 | 借鉴采纳的核心机制 | 刻意裁剪/简化的能力与原因 |
| :--- | :--- | :--- |
| **River** (`riverqueue`) | 事务同落盘原子性思想（从 `InsertTx` 演进为 `tasks + outbox` 同事务）；显式可重试与不可重试错误区分 | 裁剪纯 PG 轮询队列、单库队列锁表与 `LISTEN/NOTIFY` 直接驱动高频任务消费，避免高频状态抖动冲击 PG |
| **Svix** (`svix-server`) | PG 真相落库 + Redis 调度分离架构；按 Endpoint 隔离防止慢商户拖垮健康商户（Noisy Neighbor Isolation）；HMAC-SHA256 防篡改签名头；逐次投递流水与 DLQ 重放 | 裁剪多租户组织鉴权、EventType 目录与 `1:N` 订阅扇出路由层（见 [ADR-0001](./adr/0001-unified-http-task-delivery-model.md)），首期聚焦点对点可靠 HTTP Push 主链路 |
| **Asynq & Hookdeck** | Redis ZSet 按时间戳 `score` 排布延迟任务与失败重试；**原子 Lua 租约推迟（Visibility Lease）防捞出崩溃丢单**；`Retry-After` 与连续失败熔断保护 | 裁剪 Go SDK 函数序列化协议（改用语言无关的 HTTP JSON 契约）以及 Hookdeck 复杂的在线 Payload Transform 脚本引擎 |

---

## 三、三组件职责边界与完整端到端数据流

### 3.1 存储与中间件职责矩阵

| 组件 | 承担职责 | 关键数据结构 / Topic / 表 | 数据丢失能否自愈 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | 唯一业务真相、入口幂等防重、事务 Outbox、投递审计流水、状态机最终仲裁 | `endpoints`、`tasks`、`task_attempts`、`outbox` | 不可丢失（依赖 PG WAL 与持久化卷，单点真源） |
| **Kafka** (KRaft) | 调度与派发异步解耦、消费组水平扩缩容与分区级 `Pause` 背压（`acks=all`、至少一次投递） | Topic `ferry.tasks.ready`（多分区，固定按 `task_id` 哈希分区） | 可自愈（未搬运还在 `outbox`；已搬运未完成由 Reconciler 补回延迟池后重发） |
| **Redis** | 任意时刻延迟倒计时池、Endpoint 级三维流控（熔断/虚拟排号限流/并发槽位）、Worker 执行互斥锁 | `ferry:delayed` (ZSet)、`ferry:delayed:lease` (Hash)、`ferry:delayed:cancelled:<id>` (String PX)、`ferry:lock:task:<id>` (String NX PX)、`ferry:cb:<ep>` (Hash)、`ferry:rl:<ep>` (Hash)、`ferry:inflight:<ep>` (ZSet) | **可完全自愈**（即使 `FLUSHALL` 清空内存，`60s` PG Reconciler 游标流式扫描在途 `PENDING`/`RETRYING` 任务并回灌延迟池恢复） |

### 3.2 完整端到端数据流（ASCII 架构图）

```text
  [ Upstream Services ]
           |
           | POST /v1/tasks (Idempotency-Key, EndpointID, Payload, DeliverAt?)
           v
+---------------------------------------------------------------------------------+
|                         ferry-server (API + Control)                            |
|                         (/v1/* 统一 5s 请求超时；依赖超时返回 504)               |
|                                                                                 |
|  1. 校验 Endpoint 启用状态、合法 JSON 与 deliver_at <= now+30d，保真计算 sha256  |
|     与不含服务端 Now 的入站意图指纹 request_sha256，自定义 Headers 小写规范化      |
|  2. PG 单事务原子写入 (deadline_at 默认 max(next_run_at, now) + 2h):             |
|     - tasks (UNIQUE(endpoint_id, idempotency_key), payload=BYTEA, status=PENDING)|
|     - outbox (task_id, deliver_at)                                              |
|     - COMMIT 后触发 pg_notify('ferry_outbox', '')                                |
+---------------------------------------------------------------------------------+
           |                                                  ^
           v                                                  | (60s 游标对账兜底)
+----------------------------------+                          |
|  PostgreSQL (Source of Truth)    |<-------------------------+------------------+
|  [endpoints] [tasks] [attempts]  |                          |                  |
|  [outbox (deliver_at, id)]       |                          |                  |
+----------------------------------+                          |                  |
           |                                                  |                  |
           | Outbox Relay 双通道独立取数 (SKIP LOCKED LIMIT 100, 单批 5s 硬超时)  |
           | (LISTEN 专用连接每 30s 空闲 Ping 探活, 死链一个周期内销毁重建)       |
           v                                                  |                  |
   +-----------------------+                                  |                  |
   | 双通道按 deliver_at 拆 |                                  |                  |
   +-----------------------+                                  |                  |
     |                   |                                    |                  |
     | 立即通道 <= now()  | 延迟通道 > now() && > created_at   |                  |
     | (独立直推，无视Redis)| (Redis断连时独立退避，不堵立即通道) |                  |
     | (Kafka acks=all   |                                    | (原子批量 ZADD +  |
     |  确认后 DELETE)    +-----------------------------+      |  清租约后 DELETE) |
     v                                                 v      |                  |
+--------------------------+              +-------------------+----------------+ |
| Kafka: ferry.tasks.ready |<-------------| Redis: ferry:delayed + lease Hash  | |
| (固定按 task_id 分区)     |  100ms 轮询   | member=task_id, score=run_at_ms    | |
+--------------------------+  Lua 续租30s  +------------------------------------+ |
     |                    单轮超时<=租约一半     ^                ^                |
     v                    校验租约条件 ZREM     | 虚拟排号顺延    | 指数退避/429    |
+---------------------------------------------+----------------+--------------+ |
|                          ferry-worker (Kafka Consumer)                       | |
|                                                                              | |
|  Step A: SET ferry:lock:task:<id> <token> NX PX 抢执行锁（续期前共享 <15s）   | |
|          (争用时先查 PG 终态，未终态经 Lua 校验取消标记后写保底唤醒点再 Ack)    | |
|  Step B: 查 PG tasks + 3s 短缓存 Endpoint；早到拦截(预约/退避严格 now<next,   | |
|          立即保留 1s 容差) -> 覆写延迟池并清租约 -> 单 defer 放锁再 Ack；      | |
|          若已终态放锁确认；若禁用或超 deadline_at -> 乐观锁 CAS 转 DLQ         | |
|  Step C: 按 timeout_ms + LockGrace 续期，整条持锁链路共享统一锁预算           | |
|          lockDeadline = epTimeout + 0.75*Grace < 锁租期(续期耗尽预算即放弃出站)| |
|          + Lua [admit_endpoint.lua] (AdmitOrDefer, Redis TIME):               | |
|          1) 熔断检查 (含 HALF_OPEN 探测超时) -> 2) QPS 虚拟排号 next_free_ms  | |
|          3) ZSet 并发槽位 -> 未通过则按 1/QPS 排号顺延 (超 deadline 直转 DLQ) | |
|  Step D: 出站 HTTP 用 httpCtx(=lockDeadline，停机排空取消时立即打断慢请求)；   | |
|          原样发送 BYTEA 载荷 + X-Ferry-Task-ID + HMAC-SHA256 签名头；          | |
|          429/503 单值 Retry-After 封顶 3600s 正向抖动("0"/读体耗尽等合法零等待 | |
|          提示零延迟立即重排，非法语法回退指数退避)；响应片段与错误消息统一     | |
|          UTF-8/NUL 清洗(截断劈断的残缺多字节前缀直接丢弃)防 PG SQLSTATE 22021；| |
|          <200 或 >=600 非标准状态码记 HTTP_UNEXPECTED 直转 DLQ               | |
|  Step E: 内部结算用 lockCtx(不随停机取消连坐，受 5s 与 lockDeadline 双封顶)：  | |
|          PG 单事务写 task_attempts(含 replay_count) + (replay_count,attempt) | |
|          乐观版本 CAS 流转；RETRYING 持锁复用同一 lockCtx 写延迟池，           | |
|          剩余等待按事务提交完成后的时钟计算(写失败记 Warn 交由对账补回)；       | |
|          内层单 defer 校验 token 放锁(瞬时报错记 Warn 靠 TTL)，外层再 Ack：     | |
|          非停机偶发 PG/Redis 报错也 Ack 释放 offsetTracker 队头连续水位         | |
|          (任务由 60s Reconciler 兜底补回，绝不冻死分区提交水位)；              | |
|          停机排空取消下的报错不 Ack，保留位移交 Kafka Rebalance 重投           | |
+------------------------------------------------------------------------------+ |
     |                                                                           |
     v                                                                           |
[ Target Webhook / Internal HTTP Service ]                                       |
(或内置混沌靶场 chaos-receiver :8081)                                            |
                                                                                 |
* Reconciler 旁路协程 (默认每 60s，宽限 60s): 按 (next_run_at, id) 游标翻页     |
  排空超期在途行 -> 单条只读原子 Lua 一次读取每任务的 ZSCORE / lease / LOCK       |
  (消除非原子 Pipeline 在并发 Claim/Ack 插队下的租约误判撕裂): 仍在 ZSet 且排期   |
  晚于 PG 记录时，仅当无活跃 Schedule Lease、无 Execution Lock 且新时间仍在       |
  Deadline 内才乐观条件更新向后对齐 PG next_run_at（不覆盖池中分数）；池中排期   |
  越过 DeadlineAt 时按 max(redis_now, ceil_ms(deadline)) 原子收拢——截止已过     |
  拉回 redis_now 立即唤醒交 Worker 转 DLQ(TTL_EXPIRED)，截止未到收拢到到期点      |
  绝不提前误发 HTTP，并把 PG next_run_at 对齐到 DeadlineAt 防止到期前每轮空扫；  |
  已丢失且无锁则原子脚本 ZADD NX ferry:delayed <redis_now_ms> <id> 补回延迟池     |
  （取消标记与活跃锁均拦截写回，仅 NX 实际新增时清理孤儿租约）交 Forwarder 转发! |
```

### 3.3 有界回退与防空转证明（同时约束“环路频率”与“总存活时长”）

1. **环路频率有界（杜绝大积压空转风暴）**：当某下游限流（如 `20 QPS`）或触发熔断 `OPEN` 且瞬间涌入上万条任务时，`admit_endpoint.lua` 不采用固定 `1s` 盲目重试，而是维护每个 `Endpoint` 的虚拟空闲游标 `next_free_ms`，按 `1 / rate_limit_qps`（如每单 `+50ms`）将积压任务依次排号分摊至未来时间轴。每条受限任务仅在轮到自身配额槽位时被唤醒一次，彻底消除高频回灌对 Forwarder、共享 Kafka Topic 与 PG 读库的无效消耗。
2. **总存活时长有界（`deadline_at` 硬截断）**：创建任务入站 `deliver_at` 限制在 `now + 30d` 闭区间内，每条任务在创建或重放时均记录 `deadline_at`（默认 **`max(next_run_at, now) + 2h`**，支持环境变量覆盖）。无论在 Step B 唤醒校验、流控虚拟排号越界还是退避重试计算阶段，一旦越过 `deadline_at`，Worker 立即将其通过乐观版本 CAS 写为终态 `DEAD_LETTER`（`last_error = 'TTL_EXPIRED'`）并停止入池，从数学上保证调度环路绝对收敛。
3. **重试间隔有界且可抖动（指数退避 + 双封顶零头）**：可重试故障按默认策略推进 `next_run_at`，默认最多 6 次尝试（首次投递 + 5 次 `Retry`），5 次 `Retry` 标称间隔为 `5s -> 25s -> 2m05s -> 10m25s -> 30m`（合计约 43 分钟，`Base/Multiplier/Cap` 环境变量可配，`Cap` 默认 `30m`、上限 `24h`）；随机零头按比例与绝对上限双封顶（`FERRY_BACKOFF_JITTER_RATIO` 默认 `0.1`、`FERRY_BACKOFF_JITTER_CAP` 默认 `30s`）。`429/503` 携带的合法单值 `Retry-After` 提示（含 `"0"` 与读响应体期间耗尽的零等待提示，`nil` 才回退指数退避）先封顶至 `3600s` 再向上叠加 `[0, min(hint * ratio, jitter_cap))` 正向零头且不做二次削平；标准指数退避先按 `Cap` 封顶标称值再叠加 `[-maxJitter, +maxJitter)` 双向均衡零头，防止同批失败任务在同一时刻扎堆重试，也避免大量触顶任务被削平到同一毫秒碰撞。

---

## 四、任务生命周期状态机（持久化五态 + 复合乐观锁 + 执行锁互斥，详见 [ADR-0007](./adr/0007-tactical-ddd-and-deep-module-seams.md) 与 [ADR-0008](./adr/0008-concurrency-fencing-and-flow-control-hardening.md)）

```text
                   +-------------------+
                   |  POST /v1/tasks   |
                   | (Idempotent Init) |
                   +---------+---------+
                             |
                             v
     +------------------> [ PENDING ] ---------------------+
     |                       |                             |
     | (DLQ Replay:          | (持 Execution Lock + 准入;  | (POST /cancel 主动
     |  attempt=0,           |  禁用/过期直转 DLQ;          |  SET NX 抢到执行锁)
     |  replay_count+1,      |  不写 PG RUNNING)           v
     |  重置 deadline_at)    |                        [ CANCELLED ] (终态)
     |         +-------------+-------------+               ^
     |         |             |             |               |
     |      (2xx)      (408/429/5xx/   (非408/429的4xx或  |
     |         |        网络超时且       非标准状态码,      |
     |         |        未超上限/截止)   attempt耗尽,超    |
     |         |                         deadline_at)       |
     |         v             |         或Endpoint禁用)     |
     |   [ SUCCEEDED ]       v             |               |
     |      (终态)      [ RETRYING ] ------+---------------+ (POST /cancel 主动
     |                     |   |           |                  SET NX 抢到执行锁)
     |   (到期经 ZSet       |   +-----------+ (下次调度发现禁用/过期/上限)
     |    回灌后再次执行)    |               |
     |                     v               v
     +---------------(同上分支流转)   [ DEAD_LETTER ] (终态，允许受控重放)
```

### 状态迁移守卫规则

| 目标操作 / 事件 | 允许的前置状态 | 状态机乐观版本与互斥守卫行为 |
| :--- | :--- | :--- |
| Worker 标记投递成功 (`SUCCEEDED`) | `PENDING`、`RETRYING` | 单事务内追加 `task_attempts`（含当前 `replay_count`）并执行 `WHERE id = $1 AND replay_count = $2 AND attempt = $3 AND status IN ('PENDING','RETRYING')`；极端锁超时与取消重叠时跳过状态覆盖但保留真实发生的审计行 |
| Worker 标记失败重试 (`RETRYING`) | `PENDING`、`RETRYING` | 单事务追加 `task_attempts`、递增 `attempt`、写入退避后的 `next_run_at`（带复合乐观锁条件）；事务提交后仍在锁内复用同一个 `lockCtx` 截止时间按提交完成后的剩余等待将 `task_id` 写入 `ferry:delayed`（写失败记 `Warn` 后放锁 Ack，极端断连由 Reconciler 兜底） |
| Worker 标记死信 (`DEAD_LETTER`) | `PENDING`、`RETRYING` | 不可重试 4xx 或非标准状态码（`UNEXPECTED_HTTP_STATUS`，写 `task_attempts`）、超过 `max_attempts`（优先于 `Deadline` 检查）、算出的下次退避或当前已超 `deadline_at`、或 `Endpoint` 禁用（未发 HTTP 时不写 `task_attempts`）时通过复合乐观锁 CAS 落入，记录 `completed_at` |
| 手动取消 (`CANCELLED`) | `PENDING`、`RETRYING`（且抢占到 `Execution Lock`） | 自身先执行 `SET NX` 抢占 `Execution Lock`（抢不到说明正在执行，立即返回 `409 Conflict`）；整条持锁链路（抢锁、PG 取消事务、写入固定 `10m` TTL 取消标记 `ferry:delayed:cancelled:<id>` 与清理 `ferry:delayed`/`ferry:delayed:lease`、释放锁）共享同一 `<= min(5s, 0.75 * CancelLockTTL)` 截止时间，PG 单事务内执行 `WHERE id = $1 AND status IN ('PENDING','RETRYING')` 置 `CANCELLED` 并 `DELETE FROM outbox WHERE task_id = $1`（与在途 Outbox Relay 行锁串行），提交后即便客户端断连仍可在剩余锁内截止时间完成延迟池清理与放锁 |
| 死信重放 (`DEAD_LETTER -> PENDING`) | `DEAD_LETTER` | 单条 `POST /v1/tasks/{id}/replay` 用阻塞 `FOR UPDATE` 行锁串行化并发重放（恰好一个成功、其余 `409 TASK_NOT_REPLAYABLE`），并对 `endpoints` 行加 `FOR SHARE` 共享锁，持锁期间并发禁用被阻塞串行化、提交后按最新版本感知 `ErrEndpointDisabled`；批量 `POST /v1/dlq/replay` 用 `FOR UPDATE OF tasks SKIP LOCKED` 按 `completed_at ASC, id ASC` 先进死信先重放，锁定候选后按去重排序的 `endpoints` 执行 `enabled = TRUE ... FOR SHARE` 复查（仅对仍启用端点的任务执行更新与发件箱写入），单条集合 `UPDATE` 重置 `status='PENDING', attempt=0, replay_count=replay_count+1, next_run_at=now(), deadline_at=now()+default_ttl`，并同事务单条批量写 `outbox`；禁用端点死信只汇总不重放 |

---

## 五、目标数据库表结构设计（PostgreSQL 16）

全系统目标数据模型收敛为 **4 张核心表**（以下为完整目标架构契约；遵循 [docs/standards/database.md](./standards/database.md) 的调用方原则，4 张基础表、幂等唯一约束、`outbox` 索引与触发器已由 `migrations/0001_init.sql` 落地，`tasks_reconcile_idx` 已由 `migrations/0002_add_tasks_reconcile_index.sql` 随 Reconciler 生产查询落地，控制面任务列表与死信重放的 4 条列表索引与 2 条 `DEAD_LETTER` 部分索引已由 `migrations/0003_add_task_query_and_replay_indexes.sql` 随 `GET /v1/tasks` 与单条/批量重放生产查询落地，取消事务删发件箱所需的 `outbox_task_id_idx` 已由 `migrations/0004_add_outbox_task_id_index.sql` 落地，全生命周期入站意图指纹列 `request_sha256` 及其非空 CHECK 约束与存量回填已由 `migrations/0005_add_task_request_sha256.sql` 落地）：

```sql
CREATE TABLE endpoints (
    id                UUID PRIMARY KEY,
    name              TEXT NOT NULL,
    target_url        TEXT NOT NULL,
    signing_secret    TEXT NOT NULL DEFAULT '',
    rate_limit_qps    DOUBLE PRECISION NOT NULL DEFAULT 50 CHECK (rate_limit_qps > 0),
    max_concurrency   INT NOT NULL DEFAULT 20 CHECK (max_concurrency > 0),
    circuit_threshold INT NOT NULL DEFAULT 30 CHECK (circuit_threshold > 0),
    timeout_ms        INT NOT NULL DEFAULT 5000 CHECK (timeout_ms BETWEEN 100 AND 60000),
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    id              UUID PRIMARY KEY,
    endpoint_id     UUID NOT NULL REFERENCES endpoints(id),
    idempotency_key TEXT NOT NULL,
    payload         BYTEA NOT NULL, -- 原样保存经合法性校验的原始 JSON 字节，保证哈希与签名 100% 保真
    payload_sha256  TEXT NOT NULL,
    request_sha256  TEXT NOT NULL CHECK (request_sha256 <> ''), -- 入站意图指纹：覆盖原始载荷、小写规范化 Headers、max_attempts、deliver_at 与 deadline_at，不含服务端时钟
    headers         JSONB NOT NULL DEFAULT '{}'::jsonb,
    status          TEXT NOT NULL CHECK (status IN (
                        'PENDING', 'RETRYING',
                        'SUCCEEDED', 'DEAD_LETTER', 'CANCELLED'
                    )),
    attempt         INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 6 CHECK (max_attempts BETWEEN 1 AND 20),
    next_run_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    deadline_at     TIMESTAMPTZ NOT NULL, -- 应用层默认按 max(next_run_at, now) + 默认有效窗口(2h，环境变量可配)赋值
    last_error      TEXT NOT NULL DEFAULT '',
    replay_count    INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ
);

-- 1. 入口幂等唯一约束：同一 Endpoint 下 idempotency_key 绝对唯一
CREATE UNIQUE INDEX tasks_endpoint_idempotency_uq
    ON tasks (endpoint_id, idempotency_key);

-- 2. 部分索引（Reconciler 专用）：只索引在途任务，终态不进索引，防止千万级历史表扫描退化
CREATE INDEX tasks_reconcile_idx
    ON tasks (next_run_at ASC, id ASC)
    WHERE status IN ('PENDING', 'RETRYING');

-- 3. 列表索引（控制面 GET /v1/tasks 专用）：created_at DESC, id DESC 倒序与 Limit 截断
CREATE INDEX tasks_list_created_idx
    ON tasks (created_at DESC, id DESC);

CREATE INDEX tasks_list_status_created_idx
    ON tasks (status, created_at DESC, id DESC);

CREATE INDEX tasks_list_endpoint_created_idx
    ON tasks (endpoint_id, created_at DESC, id DESC);

CREATE INDEX tasks_list_endpoint_status_created_idx
    ON tasks (endpoint_id, status, created_at DESC, id DESC);

-- 4. 部分索引（死信检索与批量重放专用）：只索引 DEAD_LETTER 终态，先进死信（completed_at ASC）先重放
CREATE INDEX tasks_dlq_endpoint_completed_idx
    ON tasks (endpoint_id, completed_at ASC, id ASC)
    WHERE status = 'DEAD_LETTER';

CREATE INDEX tasks_dlq_completed_idx
    ON tasks (completed_at ASC, id ASC)
    WHERE status = 'DEAD_LETTER';

CREATE TABLE task_attempts (
    id               BIGSERIAL PRIMARY KEY,
    task_id          UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    replay_count     INT NOT NULL DEFAULT 0,
    attempt_no       INT NOT NULL,
    http_status      INT NOT NULL DEFAULT 0,
    duration_ms      INT NOT NULL DEFAULT 0,
    error_kind       TEXT NOT NULL DEFAULT '',
    error_message    TEXT NOT NULL DEFAULT '',
    response_snippet TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX task_attempts_task_round_idx ON task_attempts (task_id, replay_count, attempt_no);

-- 事务发件箱表：Relay 双通道推入 Kafka 或 Redis ZSet 后即刻物理 DELETE，常驻行数接近 0
CREATE TABLE outbox (
    id         BIGSERIAL PRIMARY KEY,
    task_id    UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    deliver_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 复合索引支撑立即通道 (deliver_at <= now()) 与延迟通道 (deliver_at > now() AND deliver_at > created_at) 独立无阻塞扫描
CREATE INDEX outbox_deliver_idx ON outbox (deliver_at ASC, id ASC);

-- 支撑 CancelTask 同事务按 task_id 删除待派发 outbox 行，避免延迟积压时退化为全表扫描
CREATE INDEX outbox_task_id_idx ON outbox (task_id);

-- Outbox 插入后自动触发 NOTIFY，避免业务层手写 pg_notify SQL
CREATE OR REPLACE FUNCTION notify_ferry_outbox() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('ferry_outbox', '');
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER outbox_notify_trg
    AFTER INSERT ON outbox
    FOR EACH STATEMENT EXECUTE FUNCTION notify_ferry_outbox();
```

---

## 六、高并发与外部依赖故障推演

### 6.1 六大核心故障场景逐跳恢复路径

| 故障场景 | 破坏面与直接后果 | Ferry 逐跳自愈与保护机制 |
| :--- | :--- | :--- |
| **1. PG 写完任务与 Outbox，未推 Kafka 前 API/Relay 宕机** | 任务已返回 `202 Accepted`，但 Kafka `ferry.tasks.ready` 无消息 | `outbox` 行与 `tasks` 行在同一 PG 事务提交；任意存活或重启后的 `ferry-server` Relay 协程通过 `500ms` 兜底定时器执行 `FOR UPDATE SKIP LOCKED`（绑 `5s` 硬超时）捞起该记录推入 Kafka 并物理删除 `outbox` |
| **2. Redis 不可用（分两阶段）** | ① **断连拒绝服务期间**：无法读/写熔断、限流、信号量与 `ferry:delayed`；<br>② **宕机重启内存清空后**：ZSet 倒计时任务全部蒸发 | ① **断连期间双通道隔离与 Fail-Safe**：`ferry-server /readyz` 仅以 PG 与停机排空态作为 `503` 摘流硬条件（Kafka/Redis 断连保持 `200` 并返回 `status=degraded`），入口 `POST /v1/tasks` 只依赖 PG 照常接单；Outbox 立即通道（`deliver_at <= now()`）完全不碰 Redis 照常直推 Kafka，延迟通道独立退避不堵队头，LISTEN 专用 PG 连接每 30s 空闲 Ping 探活、死链在一个探活周期内销毁并自动重建；Worker 检测到连续 Redis 失败立即**暂停拉取 Kafka** 并让出 `/readyz`；<br>② **清空恢复后自愈**：`60s` PG Reconciler 游标循环扫完 `next_run_at < now()-60s` 且不在 Redis 中的在途任务，通过 `ZADD NX` 批量回灌延迟池恢复转发，做到**零丢单** |
| **3. 下游持续超时（10s）或 5xx 风暴** | 单慢接口占满全局 HTTP 协程或制造空转风暴（Noisy Neighbor） | 1. 前 `max_concurrency` 个在途请求触发超时，连续可重试失败达 `circuit_threshold`（默认 `30`）后 `ferry:cb:<ep>` 切为 `OPEN 30s`（收到 `429 Retry-After` 同样推迟 Endpoint 冷却窗口）；<br>2. 后续到达的同 Endpoint 任务在 `admit_endpoint.lua` 微秒级被拒，不增 `attempt`，按 `1/rate_limit_qps` 虚拟排号游标 `next_free_ms` 均匀摊开写回 `ferry:delayed`，既释放 Worker 协程又消除高频空转；<br>3. 冷却后放行 **1 个带过期保护**的 `HALF_OPEN` 试探请求，通则恢复 `CLOSED`，不通继续 `OPEN`；超 `max_attempts` 或 `deadline_at` 安全落入 `DEAD_LETTER`，恢复后经 `POST /v1/dlq/replay` 平滑重放 |
| **4. Worker 收到 `SIGTERM` 优雅停机** | 在途 HTTP 请求被腰斩、已发完的 Offset 未提交、未发完的却先提交了 Offset | 1. 收到 `SIGTERM` 立即将 `/readyz` 置为 `503`（通知外部摘流）并停止从 Kafka `Poll` 新消息；<br>2. 等待 `WaitGroup` 排空所有正在执行 HTTP 请求的协程（设置 `25s` 优雅上限），让其完整写完 `task_attempts` 与 `tasks` 状态，核对持有人 token 释放执行锁；<br>3. 仅提交已完整处理的连续 Kafka Offset 后关闭连接退出；运行期偶发 PG/Redis 报错的在途消息**先放锁再 Ack** 释放 `offsetTracker` 队头连续水位（任务由 `60s` Reconciler 兜底补回），绝不冻死分区提交水位；<br>4. 若超过 `25s` 仍未排空，`drainCtx` 取消经 `httpCtx` 立即打断慢 HTTP 请求，但内部结算 `lockCtx` 与取消连坐解耦（受 `5s` 与统一锁预算 `lockDeadline` 双封顶），仍完整落库 `task_attempts` 审计、排入延迟池并放锁 Ack 提交位移；停机取消下结算自身报错的消息不 Ack，未提交 Offset 在 Kafka Rebalance 后重发，旧槽位将在 `timeout_ms + 5s` 自动过期释放 |
| **5. Worker 执行中遭遇 `kill -9` / OOM 强杀** | 未能执行清理并发槽位与删锁逻辑，且重平衡消息可能撞上未过期旧锁 | `ferry:inflight:<ep>` 槽位与 `HALF_OPEN` 试探名额均携带到期时间戳自动失效回收；新 Worker 收到重平衡消息若遇旧 `Execution Lock` 尚未过期，先查 PG 排除终态，活跃态再通过原子 Lua 校验取消标记后在延迟池写入保底唤醒点（若池中仅剩 Forwarder 临时租约则覆盖并删掉租约记录）再确认 Offset，锁过期后立即无缝续接，**绝不死锁或漏单** |
| **6. 下游已业务处理成功，但回传 `200 OK` 时断网** | Ferry 判定网络超时并按退避规则重新投递 | 遵循网络投递“至少一次”客观定理，每次投递强制携带同一 `X-Ferry-Task-ID` 与 `X-Ferry-Signature`，下游以 `X-Ferry-Task-ID` 为幂等键去重，保证业务结果“精确一次” |

### 6.2 最脆弱假设（Premise Collapse）与 10x 流量扩展瓶颈

- **最脆弱假设（Premise Collapse）**：
  - 本架构假设 **PostgreSQL 连接池与单库写入 IOPS 能承接并发入口写入与逐次 `task_attempts` 追加**，且 **Redis 处于可用状态时 Worker 才允许消费投递**。
  - 若业务演进至“部分低优通知允许在 Redis 故障时直接降级为本地内存限流”，可在 `Endpoint` 表增加 `fail_open_on_redis_down` 策略字段；当前为了优先保证脆弱下游不被打崩，坚持 Fail-Safe 暂停策略。
- **10x 流量扩展瓶颈（当吞吐从 2,000 TPS 冲击至 20,000+ TPS 时最先出现瓶颈的位置）**：
  1. **第一瓶颈：PG `tasks + task_attempts` 单库写 IOPS**——单次投递触发 `INSERT task_attempts` + `UPDATE tasks`。演进抓手：按周对 `tasks`/`task_attempts` 按 `created_at` 做 PostgreSQL 声明式分区，并将成功态的流水 `task_attempts` 转为内存环形缓冲批量 `COPY` 写入或只对失败重试落细节；
  2. **第二瓶颈：Redis 单实例热点 `ferry:delayed` ZSet 大 Key 与 Lua 单线程耗时**——当前 `AdmitOrDefer` 单脚本跨 Key 原子性建立在单实例/主从 Redis 前提下；当百万级延迟任务堆积在单个 ZSet，演进抓手：按 `hash(task_id) % 16` 将 `ferry:delayed` 拆分为 16 个分片 ZSet（`ferry:delayed:{0..15}`），若进一步演进至多机 Redis Cluster 则将准入判定与延迟池写入拆为两步并由 Reconciler 兜底；
  3. **第三瓶颈：单 Kafka Topic 分区并发度上限**——演进抓手：将 `ferry.tasks.ready` 分区数从初始 `12` 扩容并配合多副本 `ferry-worker` 水平扩缩。

---

## 七、技术栈与工程化底座（Tech Stack & Tooling）

### 7.1 核心技术栈选型（详情见 [ADR-0006](./adr/0006-tech-stack-and-engineering-tooling.md)）

| 层级 | 定稿选型 | 关键配置与工程职责 |
| :--- | :--- | :--- |
| **Go 版本与 JSON** | **`go 1.27` + `encoding/json/v2` / `jsontext`** | `go.mod` 与 `.golangci.yml` 统一锁定 `1.27`；业务编解码统一使用 Go 1.27 `encoding/json/v2` 与 `jsontext`（对应 `depguard` `json_v2` 门禁随 Milestone 1 首个代码 PR 启用） |
| **ORM 数据访问** | **`gorm.io/gorm` + `gorm.io/driver/postgres` + `gorm.io/datatypes`** | 全量接管业务 CRUD 与事务（底层复用 `pgx/v5`）；开启 `SkipDefaultTransaction: true` 与 `PrepareStmt: true` |
| **数据库迁移** | **`pressly/goose/v3`**（`embed.FS` + CLI） | 唯一 DDL 迁移入口（管建表、部分索引、约束与 `outbox` 触发器）；**严禁使用 GORM `AutoMigrate`** |
| **主键生成** | **`google/uuid`**（`uuid.NewV7()`） | 按时间戳递增有序，防止高并发 `UUIDv4` 随机写引发 PG B-Tree 索引页分裂 |
| **HTTP 路由与投递** | **标准库 `net/http`**（Go 1.22+ 增强 `ServeMux` + 定制 `http.Transport`） | 零 Web 框架承载 REST API，`/v1/*` 统一 `5s` 请求超时且依赖超时返回 `504 GATEWAY_TIMEOUT`（区别于未知错误 `500 INTERNAL_ERROR`）；出站定制连接池（`MaxIdleConns: 1000`、`MaxIdleConnsPerHost: 64`）与 `io.LimitReader` 防大响应体 OOM |
| **Kafka 客户端** | **`twmb/franz-go`**（含 `pkg/kadm`） | 纯 Go 零 CGO，默认开启幂等生产者并通过 `kgo.RecordDeliveryTimeout`（`FERRY_KAFKA_DELIVERY_TIMEOUT`，默认 `10s`，启动期校验 `>= FERRY_OUTBOX_BATCH_TIMEOUT`）限制生产缓冲过期上限；支持 `CooperativeSticky` 重平衡与分区级 `PauseFetchPartitions` 背压 |
| **Redis 客户端** | **`redis/go-redis/v9`** | 驱动 `ferry:delayed` ZSet、`ferry:delayed:lease` Hash、`ferry:delayed:cancelled:<id>` 取消标记、短锁与 `redis.NewScript`（自动 `EVALSHA` / `NOSCRIPT` 重载） |
| **结构化日志** | **`go.uber.org/zap`** | JSON 格式输出；启用 `zapcore.NewSamplerWithOptions` 防下游雪崩刷爆磁盘 I/O，并实现 GORM `logger.Interface` 接管慢 SQL 阈值告警与 `task_id` 透传，`GormLogger` 另实现 `gorm.ParamsFilter` 剥离 SQL 绑定参数，慢查询与错误日志仅记录参数化模板 |
| **配置、组装与指标** | **纯环境变量结构体 + `main.go` 显式组装 + `prometheus/client_golang`** | 12-Factor 强类型环境变量解析（零 `viper`/`fx`），优雅停机逆序显式可控，独立暴露 `/metrics` |
| **本地容器栈** | `postgres:16-alpine` + `apache/kafka:3.9.0` (KRaft) + `redis:7.4-alpine` (`--maxmemory-policy noeviction`) + `prom/prometheus` + `grafana/grafana` | Docker Compose 一键编排，无 ZooKeeper |

### 7.2 GORM + Goose 协作边界

1. **DDL 归 Goose，DML 归 GORM**：业务层不手写裸 SQL 字符串，所有表结构、部分索引（`tasks_reconcile_idx`、`tasks_dlq_endpoint_completed_idx`、`tasks_dlq_completed_idx`）及 `outbox_notify_trg` 触发器由 `goose` 管理；
2. **并发原语走 GORM `clause`**：入口幂等用 `clause.OnConflict{DoNothing: true}`，Outbox 抢占与死信批量重放用 `clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}`，状态机用条件 `Updates` 校验 `RowsAffected`；
3. **Outbox 低延迟监听**：`outbox` 插入通知由迁移触发器 `notify_ferry_outbox()` 自动发出，Go 端 Relay 直接从 `gorm.io/driver/postgres` 底层复用的 `pgx` 连接调用 `WaitForNotification(ctx)` 唤醒，无需额外驱动。

### 7.3 工程化质量门禁

具体启用规则与钩子列表直接以配置文件为唯一真相源（本地安装与校验流程见 [CONTRIBUTING.md](../CONTRIBUTING.md)）：

- **[Makefile](../Makefile)**：统一封装本地工具安装、代码格式、ADR 引用门禁、脚本校验、静态检查、短单测、真容器集成测试、容器编排、数据库迁移与黑盒验收入口；
- **[.golangci.yml](../.golangci.yml)（v2）**：强制执行跨包分层白名单（`depguard`）、Go 1.27 `encoding/json/v2`、黑盒测试包名、测试辅助函数规范与时间注入约束；
- **[.pre-commit-config.yaml](../.pre-commit-config.yaml)**：串联基础文件卫生、系统 `shellcheck` 与 `bash -n` 脚本检查、ADR 编号与完整路径校验、`gofmt`、静态检查与短单测；
- **[.github/workflows/ci.yml](../.github/workflows/ci.yml)**：并行运行 `verify`（格式、ADR 门禁、脚本、全量 lint、竞态短单测与构建）与 `integration`（真实 PG/Kafka/Redis 容器集成测试，随后跑 Milestone 1 与 Milestone 2 黑盒验收——后者覆盖 `deliver_at` 定时投递、指数退避与 `Retry-After` 恢复、死信筛选与批量重放、Redis `FLUSHALL` 对账自愈），与仓库 `Protect main` 规则集一致。

---

## 八、当前仓库树、模块分层边界与演进路线

### 8.1 当前仓库已落地结构

```text
Ferry/
├── .env.example               # 与 internal/config/config.go 对齐的环境变量示例
├── AGENTS.md                  # 场景路由入口（指向协作与分层编码规范）
├── CODING_STANDARDS.md        # 跨语言编码基线（Hard / Judgement / Smell baseline override）
├── CONTRIBUTING.md            # 本地工具安装、测试分层归属、真容器隔离与项目编码约定
├── GLOSSARY.md                # 统一语言词表（单一限界上下文，零基础设施实现泄漏）
├── Makefile                   # 开发、容器编排、集成测试与黑盒验收入口
├── README.md                  # 项目概览与快速启动说明
├── go.mod                     # Go 1.27 模块定义
├── .github/                   # GitHub Actions CI (ci.yml) 与 PR 模板 (pull_request_template.md)
├── .golangci.yml              # golangci-lint v2 静态检查与 depguard 分层门禁配置
├── .pre-commit-config.yaml    # 本地提交钩子配置
├── cmd/                       # 入口组装根（ferry-server / ferry-worker / chaos-receiver 已实现，ferry-bench 留待 M3）
├── internal/
│   ├── domain/                # 纯 Go 领域核（endpoint / task / delivery / backoff / errors）
│   ├── api/                   # 控制面 REST API、错误脱敏、任务列表与单条/批量死信重放、抢锁取消（含延迟池清理）
│   ├── scheduler/             # 双通道 OutboxRelay（LISTEN/NOTIFY + 定时兜底）、DelayedForwarder（30s 租约转发）与 Reconciler（60s 对账自愈）
│   ├── worker/                # Step A~E 投递执行、争用/早到延迟池保底回写与 SIGTERM 优雅停机排空
│   ├── infra/                 # pg / redis / kafka / httpclient 出站适配器与真容器测试（pg 含任务列表读取与 FOR UPDATE SKIP LOCKED 死信重放事务）
│   └── config/, logger/, metrics/
├── migrations/                # Goose 迁移 embed.go、0001_init.sql、0002_add_tasks_reconcile_index.sql、0003_add_task_query_and_replay_indexes.sql、0004_add_outbox_task_id_index.sql 与 0005_add_task_request_sha256.sql
├── tests/integration/         # 真实 PG + Kafka + Redis 端到端集成测试 (*_integration_test.go)
├── deploy/                    # docker-compose.yml（PostgreSQL 16 / Kafka 3.9 KRaft / Redis 7.4）
├── scripts/                   # check_adr.sh / check_scripts.sh 静态校验与 verify_m1.sh / verify_m2.sh 多进程黑盒验收脚本
└── docs/
    ├── ARCHITECTURE.md        # 本架构设计总纲
    ├── adr/                   # ADR 0001 ~ 0008
    ├── agents/                # Issue tracker、Triage 标签、领域文档与 GitHub 协作规约
    ├── specs/                 # 阶段规划文档（roadmap.md，仅作规划上下文）
    └── standards/             # 分层工程规范（go/code.md、go/testing.md、database.md、records.md）
```

### 8.2 模块分层与单向依赖边界

详见 [ADR-0007](./adr/0007-tactical-ddd-and-deep-module-seams.md)、[ADR-0008](./adr/0008-concurrency-fencing-and-flow-control-hardening.md)、[GLOSSARY.md](../GLOSSARY.md) 与 [docs/standards/go/code.md](./standards/go/code.md)：

- **零透传原则**：不设立浅层 `internal/service` 包，由 `api`、`scheduler`、`worker` 直接消费 `domain` 与消费方窄接口；`worker` 通过纯方法 `Ready() bool` 交由组装根 `cmd/ferry-worker` 暴露 `/readyz`；
- **DO/PO 隔离与隐藏式 Outbox**：`domain` 零 ORM/JSON 标签；`gorm` PO 结构体私有化于 `internal/infra/pg/models.go` 内，并以 `CreateTaskIdempotent`、`SaveDeliveryOutcome`、`ReplayDeadLetters` 与绑定 `5s` 硬超时的双通道回调切口 `ClaimAndDispatchOutbox` 隐藏事务与发件箱细节；
- **依赖方向门禁**：仅 `cmd/*` 可同时引用编排模块与 `internal/infra/*` 完成组装与编译期接口断言，其余各层通过 `.golangci.yml` `depguard` 的 `strict` 白名单与跨包隔离规则硬性拦截。

### 8.3 分阶段实施规划

Milestone 1 ~ 4 的切片边界、服务端口矩阵、目标模块目录规划与各阶段验收脚本规划统一维护在 [docs/specs/roadmap.md](./specs/roadmap.md)（规划上下文，活工单状态与进度统一维护在 GitHub Issues）。

---

## 九、规范、词表与架构决策索引（Standards, Glossary & ADRs）

- [开发与贡献指南（`CONTRIBUTING.md`）](../CONTRIBUTING.md)
- [全局编码规范（`CODING_STANDARDS.md`）](../CODING_STANDARDS.md)
- [Go 代码规范（`docs/standards/go/code.md`）](./standards/go/code.md)
- [Go 测试规范（`docs/standards/go/testing.md`）](./standards/go/testing.md)
- [数据库与迁移规范（`docs/standards/database.md`）](./standards/database.md)
- [记录同步规范（`docs/standards/records.md`）](./standards/records.md)
- [分阶段演进路线图（`docs/specs/roadmap.md`）](./specs/roadmap.md)
- [统一语言词表（`GLOSSARY.md`）](../GLOSSARY.md)
- [ADR-0001: 统一核心业务模型为可靠 HTTP 任务投递引擎](./adr/0001-unified-http-task-delivery-model.md)
- [ADR-0002: 入口事务一致性采用 PG 同事务 Outbox 与 Go 批量搬运协程](./adr/0002-transactional-outbox-batch-relay.md)
- [ADR-0003: 延迟与退避重试采用 Redis ZSet 租约倒计时池加 PG 对账兜底](./adr/0003-redis-zset-lease-and-pg-reconciler.md)
- [ADR-0004: Endpoint 级三维流控隔离与全链路三层幂等机制](./adr/0004-endpoint-flow-control-and-three-layer-idempotency.md)
- [ADR-0005: 状态机与投递明细、死信受控重放及可观测优先交付边界](./adr/0005-state-machine-dlq-replay-and-observability-boundary.md)
- [ADR-0006: Go 1.27 技术栈选型、GORM+Goose 职责边界与工程化门禁](./adr/0006-tech-stack-and-engineering-tooling.md)
- [ADR-0007: 轻量战术 DDD 聚合边界、五态持久化修正与深模块切口设计](./adr/0007-tactical-ddd-and-deep-module-seams.md)
- [ADR-0008: 调度并发围栏、流控排号防空转与载荷字节保真加固](./adr/0008-concurrency-fencing-and-flow-control-hardening.md)
