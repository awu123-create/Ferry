package integration_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/api"
	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/httpclient"
	"github.com/awu123-create/ferry/internal/infra/kafka"
	"github.com/awu123-create/ferry/internal/infra/pg"
	"github.com/awu123-create/ferry/internal/infra/redis"
	"github.com/awu123-create/ferry/internal/scheduler"
	"github.com/awu123-create/ferry/internal/worker"
)

// oneshotFault 是“仅对预登记任务第一次命中时生效”的确定性故障触发器：
// consume 命中已登记且未消费的目标即消费并返回 true，此后全部放行。
type oneshotFault struct {
	mu    sync.Mutex
	armed map[uuid.UUID]struct{}
}

func newOneshotFault(ids ...uuid.UUID) *oneshotFault {
	f := &oneshotFault{armed: make(map[uuid.UUID]struct{}, len(ids))}
	for _, id := range ids {
		f.armed[id] = struct{}{}
	}
	return f
}

func (f *oneshotFault) arm(id uuid.UUID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed[id] = struct{}{}
}

func (f *oneshotFault) consume(id uuid.UUID) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.armed[id]; !ok {
		return false
	}
	delete(f.armed, id)
	return true
}

// faultedTaskStore 包装真实 pg.Store：仅对预登记任务首次 SaveDeliveryOutcome 注入瞬时错误，
// 其余调用全部透传真实存储（嵌入具体类型而非接口，避免漏实现方法触发 nil panic）。
type faultedTaskStore struct {
	*pg.Store
	saveOutcome *oneshotFault
}

func (s *faultedTaskStore) SaveDeliveryOutcome(
	ctx context.Context,
	expectedReplayCount, expectedAttempt int,
	task domain.Task,
	attempt domain.DeliveryAttempt,
) (bool, error) {
	if s.saveOutcome.consume(task.ID) {
		return false, errors.New("simulated transient postgres failure in SaveDeliveryOutcome")
	}
	return s.Store.SaveDeliveryOutcome(ctx, expectedReplayCount, expectedAttempt, task, attempt)
}

// faultedDelayedScheduler 包装真实 redis.Client：仅对预登记任务首次 ScheduleDelayed 注入错误，
// 模拟 Worker 写 PG RETRYING 成功后写延迟池失败的半途故障；DeferContendedTask 透传。
type faultedDelayedScheduler struct {
	*redis.Client
	schedule *oneshotFault
}

func (d *faultedDelayedScheduler) ScheduleDelayed(ctx context.Context, taskID uuid.UUID, runAt time.Time, minDelay time.Duration) error {
	if d.schedule.consume(taskID) {
		return errors.New("simulated redis failure in ScheduleDelayed")
	}
	return d.Client.ScheduleDelayed(ctx, taskID, runAt, minDelay)
}

// faultedDelayedQueue 包装真实 redis.Client：携带目标任务的批次首次 AckDelayed 注入错误，
// 模拟 DelayedForwarder 发布 Kafka 成功后收尾删除失败的半途故障；ClaimDelayed 透传。
type faultedDelayedQueue struct {
	*redis.Client
	ack *oneshotFault
}

func (q *faultedDelayedQueue) AckDelayed(ctx context.Context, batch domain.DelayedLeaseBatch) error {
	for _, id := range batch.TaskIDs {
		if q.ack.consume(id) {
			return errors.New("simulated redis failure in AckDelayed")
		}
	}
	return q.Client.AckDelayed(ctx, batch)
}

// flakyPublisher 包装真实 ReadyProducer：携带目标任务的批次先完整发给真实 Kafka，
// 随后返回错误使 PG outbox 占用事务回滚保留行，交由下一轮重发整批。
type flakyPublisher struct {
	*kafka.ReadyProducer
	publish  *oneshotFault
	injected atomic.Int32
}

func (p *flakyPublisher) PublishTaskIDs(ctx context.Context, taskIDs []uuid.UUID) error {
	for _, id := range taskIDs {
		if p.publish.consume(id) {
			if err := p.ReadyProducer.PublishTaskIDs(ctx, taskIDs); err != nil {
				return err
			}
			p.injected.Add(1)
			return errors.New("simulated partial publish failure after batch was sent")
		}
	}
	return p.ReadyProducer.PublishTaskIDs(ctx, taskIDs)
}

// expiringExecutionLocker 模拟执行锁租期短于投递耗时的脑裂：抢锁真实落键但 TTL 压到 shortTTL，
// 续期谎报成功不延长真实 TTL，锁在出站 HTTP 途中最先过期，放行并发取消/重放接管。
type expiringExecutionLocker struct {
	*redis.Client
	shortTTL time.Duration
}

func (l *expiringExecutionLocker) AcquireExecutionLock(ctx context.Context, taskID uuid.UUID, ttl time.Duration) (string, bool, error) {
	return l.Client.AcquireExecutionLock(ctx, taskID, l.shortTTL)
}

func (l *expiringExecutionLocker) ExtendExecutionLock(_ context.Context, _ uuid.UUID, _ string, _ time.Duration) (bool, error) {
	return true, nil
}

// failingCancelDelayed 包装真实 redis.Client：预登记任务的 CancelDelayed 注入错误，
// 模拟 API 取消落盘成功后延迟池清理失败的半途故障。
type failingCancelDelayed struct {
	*redis.Client
	fail *oneshotFault
}

func (c *failingCancelDelayed) CancelDelayed(ctx context.Context, taskID uuid.UUID, cancelMarkerTTL time.Duration) error {
	if c.fail.consume(taskID) {
		return errors.New("simulated redis failure in CancelDelayed")
	}
	return c.Client.CancelDelayed(ctx, taskID, cancelMarkerTTL)
}

func faultWorkerConfig(backoff domain.BackoffPolicy) worker.Config {
	return worker.Config{
		Concurrency:          8,
		LockGrace:            10 * time.Second,
		LockFallbackDelay:    500 * time.Millisecond,
		Backoff:              backoff,
		ShutdownDrainTimeout: 10 * time.Second,
	}
}

// TestFaultInjection_SaveDeliveryOutcomeErrorStillAcksAndReconcilesIntegration：
// 下游已收 200 OK，Worker SaveDeliveryOutcome 首次遭遇模拟瞬时 PG 错误 ->
// 先放锁再 Ack 推进同分区水位（后续任务不阻塞），Reconciler 对账补回延迟池后二次投递收敛 SUCCEEDED；
// 靶场命中 >= 2，最终 task_attempts 与终态一致，静止收敛后终态分毫未动。
func TestFaultInjection_SaveDeliveryOutcomeErrorStillAcksAndReconcilesIntegration(t *testing.T) {
	rec := newDeliveryRecorder("")
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	// 单分区：两条任务同分区有序消费，可用水位断言证明报错消息未冻结提交。
	h := newFlowHarnessWithOptions(t, domain.BackoffPolicy{}, 1)
	ep := h.createEndpoint("fault-save-outcome", downstream.URL, "", 5000)

	glitchCode, glitchTask := h.createTaskWithDeliverAt(ep.ID, "fault-save-glitch", nil)
	if glitchCode != http.StatusAccepted {
		t.Fatalf("expected 202 for glitch task, got %d", glitchCode)
	}
	nextCode, nextTask := h.createTaskWithDeliverAt(ep.ID, "fault-save-next", nil)
	if nextCode != http.StatusAccepted {
		t.Fatalf("expected 202 for next task, got %d", nextCode)
	}

	tasks := &faultedTaskStore{Store: h.pgStore, saveOutcome: newOneshotFault(glitchTask.ID)}
	sender := httpclient.NewSender(1024)
	customWorker, err := worker.NewWorker(zap.NewNop(), h.reader, tasks, h.pgStore, h.redisCli, h.redisCli, sender, faultWorkerConfig(domain.BackoffPolicy{}))
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	workerRunner := &bgRunner{t: t, name: "Worker(faulted store)", run: customWorker.Run, stopTimeout: 12 * time.Second}

	h.relayRunner.start()
	h.reconcilerRunner.start()
	h.forwarderRunner.start()
	workerRunner.start()
	t.Cleanup(workerRunner.stop)

	// 同分区后续任务照常投递成功：报错消息的 Ack 已释放队头连续水位槽位。
	waitUntil(t, defaultIntegrationWaitTime, "next task delivers despite glitch task failure", func() bool {
		return h.getTask(nextTask.ID).Status == string(domain.TaskStatusSucceeded)
	})
	// 报错任务经 Reconciler 对账补回延迟池并二次投递收敛。
	waitUntil(t, defaultIntegrationWaitTime, "glitch task self-heals to SUCCEEDED after reconciliation", func() bool {
		return h.getTask(glitchTask.ID).Status == string(domain.TaskStatusSucceeded)
	})

	final := h.snapshotTask(glitchTask.ID)
	if hits := rec.hits(glitchTask.ID); hits < 2 {
		t.Fatalf("expected glitch task downstream hits >= 2, got %d", hits)
	}
	db := h.openRawPG(t)
	rows := h.attemptRows(t, db, glitchTask.ID)
	if len(rows) != final.Attempt {
		t.Fatalf("glitch task attempts out of sync: rows=%d task.attempt=%d", len(rows), final.Attempt)
	}
	assertLayerOneAttemptBounds(t, final, rows)
	rec.assertTaskFidelity(t, final)

	// 消费组位移推进覆盖两条消息：报错消息的 Ack 确实释放了分区水位。
	brokers := integrationKafkaBrokers(t)
	waitUntil(t, defaultIntegrationWaitTime, "consumer group offset covers both messages", func() bool {
		at, ok := committedGroupOffset(t, brokers, h.groupID, h.topic)
		return ok && at >= 2
	})

	snap := h.snapshotTask(glitchTask.ID)
	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "glitch task after quiesce", snap, h.snapshotTask(glitchTask.ID))
}

// TestFaultInjection_CancelDelayedCleanupFailureZeroDownstreamHitsIntegration：
// API 提交 PG CANCELLED 成功，但 CancelDelayed 清理 Redis 失败 -> API 仍返回 200 OK 且任务落盘 CANCELLED，
// 延迟池残留成员到期被 DelayedForwarder 转发后由 Worker 终态守卫安全消解，
// 下游靶场 0 次命中（对照探针任务确认消费组已越过该点），静止收敛全清零。
func TestFaultInjection_CancelDelayedCleanupFailureZeroDownstreamHitsIntegration(t *testing.T) {
	rec := newDeliveryRecorder("")
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	ep := h.createEndpoint("fault-cancel-delayed", downstream.URL, "", 5000)

	// 故障版控制面：CancelDelayed 对预登记任务注入错误，其余行为与 harness 主 API 完全一致。
	faultCancel := &failingCancelDelayed{Client: h.redisCli, fail: newOneshotFault()}
	handler, err := api.NewHandler(
		zap.NewNop(),
		h.pgStore,
		h.pgStore,
		h.redisCli,
		faultCancel,
		nil,
		api.HandlerConfig{
			DefaultMaxAttempts: config.DefaultMaxAttempts,
			DefaultTaskWindow:  config.DefaultTaskWindow,
			MaxPayloadBytes:    1 << 20,
			CancelLockTTL:      10 * time.Second,
		},
	)
	if err != nil {
		t.Fatalf("NewHandler(fault canceller) failed: %v", err)
	}
	apiSrv := httptest.NewServer(handler)
	t.Cleanup(apiSrv.Close)

	// 暂不启动 DelayedForwarder：确保残留断言前不会被提前捞走取消成员。
	h.relayRunner.start()
	h.workerRunner.start()

	dueAt := h.redisNow().Add(1500 * time.Millisecond)
	cancelCode, cancelTask := h.createTaskWithDeliverAt(ep.ID, "fault-cancel-target", &dueAt)
	if cancelCode != http.StatusAccepted {
		t.Fatalf("expected 202 for cancel target, got %d", cancelCode)
	}
	// 对照探针：更晚到期的同端点任务，其送达证明消费组已越过取消残留成员的转发点。
	probeAt := h.redisNow().Add(2500 * time.Millisecond)
	probeCode, probeTask := h.createTaskWithDeliverAt(ep.ID, "fault-cancel-probe", &probeAt)
	if probeCode != http.StatusAccepted {
		t.Fatalf("expected 202 for probe task, got %d", probeCode)
	}
	for _, task := range []taskResp{cancelTask, probeTask} {
		waitTask := task
		waitUntil(t, 5*time.Second, "task enters delayed pool", func() bool {
			_, ok := h.delayedScore(waitTask.ID)
			return ok
		})
	}

	faultCancel.fail.arm(cancelTask.ID)
	cancelHTTPCode, cancelBody := cancelViaAPI(t, apiSrv.URL, cancelTask.ID)
	if cancelHTTPCode != http.StatusOK {
		t.Fatalf("cancel expected 200 OK despite delayed cleanup failure, got %d: %s", cancelHTTPCode, cancelBody)
	}
	if got := h.getTask(cancelTask.ID).Status; got != string(domain.TaskStatusCancelled) {
		t.Fatalf("expected task CANCELLED in postgres, got %s", got)
	}
	cancelSnap := h.snapshotTask(cancelTask.ID)

	// 清理失败的直接证据：延迟池成员残留未删。
	if _, ok := h.delayedScore(cancelTask.ID); !ok {
		t.Fatal("expected cancelled task residue still present in delayed pool after failed cleanup")
	}

	// 残留存在性断言完成后才启动 DelayedForwarder：让取消残留成员与对照探针到期转发。
	h.forwarderRunner.start()

	// 对照探针送达：Forwarder 已捞走取消残留成员、消费组已越过该时间点。
	waitUntil(t, defaultIntegrationWaitTime, "probe task delivers past the cancelled residue", func() bool {
		return h.getTask(probeTask.ID).Status == string(domain.TaskStatusSucceeded)
	})
	if hits := rec.hits(cancelTask.ID); hits != 0 {
		t.Fatalf("cancelled residue must never reach downstream, got %d hits", hits)
	}
	if hits := rec.hits(probeTask.ID); hits != 1 {
		t.Fatalf("expected probe task exactly 1 downstream hit, got %d", hits)
	}

	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "cancelled task after quiesce", cancelSnap, h.snapshotTask(cancelTask.ID))
}

// TestFaultInjection_ScheduleRetryRedisFailureReconcilerRestoresIntegration：
// Worker 写 PG RETRYING 成功 + ScheduleRetry 写 Redis 延迟池失败 ->
// Reconciler 扫描发现池中缺失按 ZADD NX 补回 -> DelayedForwarder 到期转发 -> 下游次轮 200 收敛 SUCCEEDED。
func TestFaultInjection_ScheduleRetryRedisFailureReconcilerRestoresIntegration(t *testing.T) {
	shortBackoff := domain.BackoffPolicy{
		Base:        100 * time.Millisecond,
		Multiplier:  2,
		Cap:         500 * time.Millisecond,
		JitterRatio: 0.1,
		JitterCap:   20 * time.Millisecond,
	}

	rec := newDeliveryRecorder("")
	// 下游首轮 500 触发真实退避，次轮 200 收敛；靶场只有本任务，按 AttemptNo 区分轮次。
	rec.respond = func(d recordedDelivery, req *http.Request, w http.ResponseWriter) {
		if d.AttemptNo == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarnessWithBackoff(t, shortBackoff)
	ep := h.createEndpoint("fault-schedule-retry", downstream.URL, "", 5000)

	taskCode, target := h.createTaskWithDeliverAt(ep.ID, "fault-schedule-retry-1", nil)
	if taskCode != http.StatusAccepted {
		t.Fatalf("expected 202 for target task, got %d", taskCode)
	}

	delayed := &faultedDelayedScheduler{Client: h.redisCli, schedule: newOneshotFault(target.ID)}
	sender := httpclient.NewSender(1024)
	customWorker, err := worker.NewWorker(zap.NewNop(), h.reader, h.pgStore, h.pgStore, h.redisCli, delayed, sender, faultWorkerConfig(shortBackoff))
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	workerRunner := &bgRunner{t: t, name: "Worker(faulted scheduler)", run: customWorker.Run, stopTimeout: 12 * time.Second}

	// 暂不启动 Reconciler：先在无对账干预的窗口内观察 RETRYING 与延迟池缺失，避免瞬态轮询竞态。
	h.relayRunner.start()
	h.forwarderRunner.start()
	workerRunner.start()
	t.Cleanup(workerRunner.stop)

	// 首轮 500 真实进入 RETRYING：PG 落盘成功，写池失败的恢复路径只剩 Reconciler 对账补回。
	waitUntil(t, defaultIntegrationWaitTime, "target enters RETRYING despite delayed-pool write failure", func() bool {
		return h.getTask(target.ID).Status == string(domain.TaskStatusRetrying)
	})
	// ScheduleRetry 注入失败的直接证据：RETRYING 落盘后延迟池确实缺失该成员。
	if _, ok := h.delayedScore(target.ID); ok {
		t.Fatal("expected retrying task missing from delayed pool after injected ScheduleDelayed failure")
	}

	h.reconcilerRunner.start()
	waitUntil(t, defaultIntegrationWaitTime, "target self-heals to SUCCEEDED after reconciler restore", func() bool {
		return h.getTask(target.ID).Status == string(domain.TaskStatusSucceeded)
	})

	final := h.snapshotTask(target.ID)
	if hits := rec.hits(target.ID); hits != 2 {
		t.Fatalf("expected exactly 2 downstream hits (500 then 200), got %d", hits)
	}
	db := h.openRawPG(t)
	rows := h.attemptRows(t, db, target.ID)
	if len(rows) != 2 || final.Attempt != 2 {
		t.Fatalf("expected 2 attempt rows and task.attempt=2, got rows=%d attempt=%d", len(rows), final.Attempt)
	}
	assertLayerOneAttemptBounds(t, final, rows)
	rec.assertTaskFidelity(t, final)

	snap := h.snapshotTask(target.ID)
	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "retried task after quiesce", snap, h.snapshotTask(target.ID))
}

// TestFaultInjection_DelayedForwarderAckFailureRepublishesIdempotentlyIntegration：
// DelayedForwarder 发布 Kafka 成功但首次 AckDelayed 报错（短租约 300ms）->
// 租约过期后同批任务再次转发，重投消息由执行锁与终态守卫幂等消解，最终仅收敛至 SUCCEEDED。
func TestFaultInjection_DelayedForwarderAckFailureRepublishesIdempotentlyIntegration(t *testing.T) {
	rec := newDeliveryRecorder("")
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	ep := h.createEndpoint("fault-forwarder-ack", downstream.URL, "", 5000)

	dueAt := h.redisNow().Add(1500 * time.Millisecond)
	taskCode, target := h.createTaskWithDeliverAt(ep.ID, "fault-forwarder-ack-1", &dueAt)
	if taskCode != http.StatusAccepted {
		t.Fatalf("expected 202 for delayed task, got %d", taskCode)
	}
	queue := &faultedDelayedQueue{Client: h.redisCli, ack: newOneshotFault(target.ID)}
	forwarder, err := scheduler.NewDelayedForwarder(zap.NewNop(), queue, h.producer, scheduler.DelayedForwarderConfig{
		BatchSize:       50,
		PollInterval:    50 * time.Millisecond,
		LeaseTTL:        300 * time.Millisecond,
		ErrorBackoffCap: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDelayedForwarder(faulted queue) failed: %v", err)
	}
	forwarderRunner := &bgRunner{t: t, name: "DelayedForwarder(faulted ack)", run: forwarder.Run, stopTimeout: 5 * time.Second}

	// 暂不启动 DelayedForwarder：先确认任务经延迟通道入池，再放行转发。
	h.relayRunner.start()
	h.workerRunner.start()
	t.Cleanup(forwarderRunner.stop)

	waitUntil(t, 5*time.Second, "delayed task enters pool", func() bool {
		_, ok := h.delayedScore(target.ID)
		return ok
	})
	forwarderRunner.start()

	waitUntil(t, defaultIntegrationWaitTime, "target converges to SUCCEEDED after republish", func() bool {
		return h.getTask(target.ID).Status == string(domain.TaskStatusSucceeded)
	})

	final := h.snapshotTask(target.ID)
	if hits := rec.hits(target.ID); hits < 1 {
		t.Fatalf("expected target downstream hits >= 1, got %d", hits)
	}
	db := h.openRawPG(t)
	rows := h.attemptRows(t, db, target.ID)
	if len(rows) != final.Attempt {
		t.Fatalf("target attempts out of sync: rows=%d task.attempt=%d", len(rows), final.Attempt)
	}
	assertLayerOneAttemptBounds(t, final, rows)
	rec.assertTaskFidelity(t, final)

	snap := h.snapshotTask(target.ID)
	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "republished task after quiesce", snap, h.snapshotTask(target.ID))
}

// TestFaultInjection_OutboxRelayPartialPublishFailureResendsIdempotentlyIntegration：
// OutboxRelay 批量发布部分消息已发出给真实 producer 后返回错误 -> PG outbox 事务回滚保留行 ->
// 下一轮重发整批 -> 已发任务收到重投消息后由终态守卫幂等消解，全部收敛 SUCCEEDED。
func TestFaultInjection_OutboxRelayPartialPublishFailureResendsIdempotentlyIntegration(t *testing.T) {
	rec := newDeliveryRecorder("")
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	ep := h.createEndpoint("fault-relay-partial", downstream.URL, "", 5000)

	firstCode, firstTask := h.createTaskWithDeliverAt(ep.ID, "fault-relay-partial-1", nil)
	if firstCode != http.StatusAccepted {
		t.Fatalf("expected 202 for first task, got %d", firstCode)
	}
	secondCode, secondTask := h.createTaskWithDeliverAt(ep.ID, "fault-relay-partial-2", nil)
	if secondCode != http.StatusAccepted {
		t.Fatalf("expected 202 for second task, got %d", secondCode)
	}

	pub := &flakyPublisher{ReadyProducer: h.producer, publish: newOneshotFault(firstTask.ID)}
	relay, err := scheduler.NewOutboxRelay(zap.NewNop(), h.pgStore, pub, h.redisCli, scheduler.OutboxRelayConfig{
		BatchSize:       50,
		PollInterval:    100 * time.Millisecond,
		BatchTimeout:    5 * time.Second,
		ErrorBackoffCap: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewOutboxRelay(faulted publisher) failed: %v", err)
	}
	relayRunner := &bgRunner{t: t, name: "OutboxRelay(faulted publisher)", run: relay.Run, stopTimeout: 5 * time.Second}

	relayRunner.start()
	h.workerRunner.start()
	h.forwarderRunner.start()
	t.Cleanup(relayRunner.stop)

	for _, task := range []taskResp{firstTask, secondTask} {
		waitTask := task
		waitUntil(t, defaultIntegrationWaitTime, "task converges to SUCCEEDED after batch resend", func() bool {
			return h.getTask(waitTask.ID).Status == string(domain.TaskStatusSucceeded)
		})
	}
	if injected := pub.injected.Load(); injected != 1 {
		t.Fatalf("expected exactly 1 injected partial-publish failure, got %d", injected)
	}

	db := h.openRawPG(t)
	for _, task := range []taskResp{firstTask, secondTask} {
		final := h.snapshotTask(task.ID)
		if hits := rec.hits(task.ID); hits < 1 {
			t.Fatalf("task %s expected downstream hits >= 1, got %d", task.ID, hits)
		}
		rows := h.attemptRows(t, db, task.ID)
		if len(rows) != final.Attempt {
			t.Fatalf("task %s attempts out of sync: rows=%d task.attempt=%d", task.ID, len(rows), final.Attempt)
		}
		assertLayerOneAttemptBounds(t, final, rows)
		rec.assertTaskFidelity(t, final)
	}

	// 重投消息可能触发执行锁争用的 DeferContendedTask 唤醒点（默认 epTimeout+LockGrace=15s），
	// 放宽静止收敛窗口确保与锁租期不撞窗。
	h.assertQuiesced(t, 25*time.Second)
}

// TestFaultInjection_ExecutionLockExpirySplitBrainIntegration：
// 短执行锁过期脑裂：Worker A 持锁中途锁真实过期（短 TTL + 续期失效），慢请求仍在途时 API 并发取消抢到锁
// 落盘 CANCELLED -> A 的 SaveDeliveryOutcome 复合乐观锁 CAS 未命中，终态不可逆；
// 靶场双发至多 1 次送达 + task_attempts 保留 1 条审计行且无唯一键错误。
func TestFaultInjection_ExecutionLockExpirySplitBrainIntegration(t *testing.T) {
	// 通道栅栏替代固定睡眠：靶场收到 /hold 请求即通知 inFlight 并挂起，
	// 主协程确认短锁过期、并发取消落盘 CANCELLED 后才 close(release) 放行慢请求返回 200。
	inFlight := make(chan struct{})
	var inFlightOnce sync.Once
	release := make(chan struct{})
	rec := newDeliveryRecorder("")
	rec.respond = func(_ recordedDelivery, req *http.Request, w http.ResponseWriter) {
		if req.URL.Path == "/hold" {
			inFlightOnce.Do(func() { close(inFlight) })
			select {
			case <-release:
			case <-req.Context().Done():
			}
		}
		w.WriteHeader(http.StatusOK)
	}
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	ep := h.createEndpoint("fault-split-brain", downstream.URL+"/hold", "", 5000)

	taskCode, target := h.createTaskWithDeliverAt(ep.ID, "fault-split-brain-1", nil)
	if taskCode != http.StatusAccepted {
		t.Fatalf("expected 202 for split-brain task, got %d", taskCode)
	}

	locker := &expiringExecutionLocker{Client: h.redisCli, shortTTL: 300 * time.Millisecond}
	sender := httpclient.NewSender(1024)
	splitWorker, err := worker.NewWorker(zap.NewNop(), h.reader, h.pgStore, h.pgStore, locker, h.redisCli, sender, faultWorkerConfig(domain.BackoffPolicy{}))
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	workerRunner := &bgRunner{t: t, name: "Worker(expiring lock)", run: splitWorker.Run, stopTimeout: 12 * time.Second}

	h.relayRunner.start()
	workerRunner.start()
	t.Cleanup(workerRunner.stop)

	// 慢请求已到达下游并被栅栏挂起（无登记竞态：路径即语义）。
	select {
	case <-inFlight:
	case <-time.After(defaultIntegrationWaitTime):
		t.Fatal("timed out waiting for held delivery to reach downstream")
	}
	lockKey := "ferry:lock:task:" + target.ID.String()
	waitUntil(t, 3*time.Second, "short execution lock expires during in-flight delivery", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return h.rawRedis.Exists(ctx, lockKey).Val() == 0
	})

	// 锁已过期而慢请求仍在途：API 并发取消抢到锁并落盘 CANCELLED。
	cancelHTTPCode, cancelBody := h.doJSON(http.MethodPost, "/v1/tasks/"+target.ID.String()+"/cancel", nil, nil)
	if cancelHTTPCode != http.StatusOK {
		t.Fatalf("concurrent cancel expected 200 OK after lock expiry, got %d: %s", cancelHTTPCode, cancelBody)
	}
	cancelSnap := h.snapshotTask(target.ID)
	if cancelSnap.Status != domain.TaskStatusCancelled {
		t.Fatalf("expected task CANCELLED by concurrent cancel, got %s", cancelSnap.Status)
	}
	close(release)

	// 慢请求返回后 A 的落库被 CAS 拦截：保留 1 条审计行，终态仍是 CANCELLED 分毫未动。
	db := h.openRawPG(t)
	waitUntil(t, defaultIntegrationWaitTime, "stale worker outcome audit row lands", func() bool {
		return len(h.attemptRows(t, db, target.ID)) >= 1
	})
	rows := h.attemptRows(t, db, target.ID)
	if len(rows) > 2 {
		t.Fatalf("expected at most 2 audit rows for split-brain task, got %d", len(rows))
	}
	final := h.snapshotTask(target.ID)
	assertLayerOneAttemptBounds(t, final, rows)
	if hits := rec.hits(target.ID); hits > 2 {
		t.Fatalf("expected at most 2 downstream hits, got %d", hits)
	}

	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "cancelled task after stale outcome save", cancelSnap, h.snapshotTask(target.ID))
}

// cancelViaAPI 向指定控制面地址提交任务取消并返回状态码与响应体。
func cancelViaAPI(t *testing.T, baseURL string, taskID uuid.UUID) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/tasks/"+taskID.String()+"/cancel", nil)
	if err != nil {
		t.Fatalf("build cancel request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("cancel request failed: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read cancel response: %v", err)
	}
	return resp.StatusCode, body
}
