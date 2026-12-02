package integration_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/scheduler"
)

// snapshotTask 读取任务的持久化快照（状态、尝试计数与完成时间），用于对照终态是否分毫未动。
func (h *flowHarness) snapshotTask(id uuid.UUID) domain.Task {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	task, err := h.pgStore.GetTask(ctx, id)
	if err != nil {
		h.t.Fatalf("GetTask(%s) failed: %v", id, err)
	}
	return task
}

func assertTaskSnapshotUnchanged(t *testing.T, name string, snap, cur domain.Task) {
	t.Helper()
	if cur.Status != snap.Status {
		t.Fatalf("%s status changed: got %s want %s", name, cur.Status, snap.Status)
	}
	if cur.Attempt != snap.Attempt {
		t.Fatalf("%s attempt changed: got %d want %d", name, cur.Attempt, snap.Attempt)
	}
	if (snap.CompletedAt == nil) != (cur.CompletedAt == nil) {
		t.Fatalf("%s completed_at presence changed: snap=%v cur=%v", name, snap.CompletedAt, cur.CompletedAt)
	}
	if snap.CompletedAt != nil && !cur.CompletedAt.Equal(*snap.CompletedAt) {
		t.Fatalf("%s completed_at changed: got %v want %v", name, cur.CompletedAt, snap.CompletedAt)
	}
}

// TestReconciliationFlushDBDisasterSelfHealsAcrossPagesIntegration 模拟 Redis 内存全量蒸发：
// 对测试隔离库执行 FlushDB 后，后台对账按 BatchSize=2 跨页补回全部在途任务并最终 SUCCEEDED，
// 同库三条终态对照任务（SUCCEEDED / DEAD_LETTER / CANCELLED）的状态、尝试计数与完成时间分毫未变。
func TestReconciliationFlushDBDisasterSelfHealsAcrossPagesIntegration(t *testing.T) {
	var mu sync.Mutex
	hitsByTask := make(map[string]int)
	var h *flowHarness

	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		taskID := r.Header.Get("X-Ferry-Task-ID")
		mu.Lock()
		hitsByTask[taskID]++
		count := hitsByTask[taskID]
		mu.Unlock()

		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/flaky":
			// 首次投递真实返回 500 让任务进入 RETRYING，重试后恢复 200。
			if count == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/dead":
			w.WriteHeader(http.StatusBadRequest)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(downstream.Close)

	h = newFlowHarness(t)
	ctx := context.Background()

	h.relayRunner.start()
	h.workerRunner.start()

	epOK := h.createEndpoint("recon-ok", downstream.URL+"/ok", "", 5000)
	epFlaky := h.createEndpoint("recon-flaky", downstream.URL+"/flaky", "", 5000)
	epDead := h.createEndpoint("recon-dead", downstream.URL+"/dead", "", 5000)

	// 多条未来定时任务：FlushDB 后由对账按 BatchSize=2 跨页找回。
	futureAt := h.redisNow().Add(1500 * time.Millisecond)
	var inflight []taskResp
	for i := range 5 {
		code, task := h.createTaskWithDeliverAt(epOK.ID, fmt.Sprintf("recon-future-%d", i), &futureAt)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for future task %d, got %d", i, code)
		}
		inflight = append(inflight, task)
	}
	for _, task := range inflight {
		finalTask := task
		waitUntil(t, 5*time.Second, "future task enters delayed pool", func() bool {
			_, ok := h.delayedScore(finalTask.ID)
			return ok
		})
	}

	// 一条经下游 500 真实进入 RETRYING 的任务，等待其退避排期写回延迟池。
	flakyCode, flakyTask := h.createTaskWithDeliverAt(epFlaky.ID, "recon-flaky-1", nil)
	if flakyCode != http.StatusAccepted {
		t.Fatalf("expected 202 for flaky task, got %d", flakyCode)
	}
	waitUntil(t, defaultIntegrationWaitTime, "flaky task enters RETRYING", func() bool {
		return h.getTask(flakyTask.ID).Status == string(domain.TaskStatusRetrying)
	})
	waitUntil(t, 5*time.Second, "flaky retry schedule back in delayed pool", func() bool {
		_, ok := h.delayedScore(flakyTask.ID)
		return ok
	})

	// 三种终态对照任务：SUCCEEDED、DEAD_LETTER 与延迟排队期间主动取消的 CANCELLED。
	immCode, okTask := h.createTaskWithDeliverAt(epOK.ID, "recon-terminal-ok", nil)
	if immCode != http.StatusAccepted {
		t.Fatalf("expected 202 for terminal-ok task, got %d", immCode)
	}
	waitUntil(t, defaultIntegrationWaitTime, "terminal-ok task succeeds", func() bool {
		return h.getTask(okTask.ID).Status == string(domain.TaskStatusSucceeded)
	})

	deadCode, deadTask := h.createTaskWithDeliverAt(epDead.ID, "recon-terminal-dead", nil)
	if deadCode != http.StatusAccepted {
		t.Fatalf("expected 202 for terminal-dead task, got %d", deadCode)
	}
	waitUntil(t, defaultIntegrationWaitTime, "terminal-dead task enters DEAD_LETTER", func() bool {
		return h.getTask(deadTask.ID).Status == string(domain.TaskStatusDeadLetter)
	})

	farFuture := h.redisNow().Add(30 * time.Minute)
	cancelCode, cancelTask := h.createTaskWithDeliverAt(epOK.ID, "recon-terminal-cancel", &farFuture)
	if cancelCode != http.StatusAccepted {
		t.Fatalf("expected 202 for terminal-cancel task, got %d", cancelCode)
	}
	waitUntil(t, 5*time.Second, "terminal-cancel task enters delayed pool", func() bool {
		_, ok := h.delayedScore(cancelTask.ID)
		return ok
	})
	cancelHTTPCode, cancelBody := h.doJSON(http.MethodPost, "/v1/tasks/"+cancelTask.ID.String()+"/cancel", nil, nil)
	if cancelHTTPCode != http.StatusOK {
		t.Fatalf("cancel terminal task expected 200, got %d: %s", cancelHTTPCode, cancelBody)
	}

	okSnap := h.snapshotTask(okTask.ID)
	deadSnap := h.snapshotTask(deadTask.ID)
	cancelSnap := h.snapshotTask(cancelTask.ID)

	// 灾难瞬间：清空整个测试隔离 Redis 库。
	flushCtx, cancelFlush := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFlush()
	if err := h.redisCli.Raw().FlushDB(flushCtx).Err(); err != nil {
		t.Fatalf("FlushDB failed: %v", err)
	}
	if _, exists := h.delayedScore(inflight[0].ID); exists {
		t.Fatal("expected delayed pool wiped by FlushDB")
	}

	// 启动对账、转发与消费，全部在途任务自动找回并最终 SUCCEEDED。
	h.reconcilerRunner.start()
	h.forwarderRunner.start()

	allInflight := append(append([]taskResp(nil), inflight...), flakyTask)
	for _, task := range allInflight {
		finalTask := task
		waitUntil(t, 25*time.Second, "in-flight task self-heals to SUCCEEDED after FlushDB", func() bool {
			return h.getTask(finalTask.ID).Status == string(domain.TaskStatusSucceeded)
		})
	}

	// 终态对照任务分毫未变：对账只认 PENDING/RETRYING，绝不复活终态。
	assertTaskSnapshotUnchanged(t, "succeeded control", okSnap, h.snapshotTask(okTask.ID))
	assertTaskSnapshotUnchanged(t, "dead-letter control", deadSnap, h.snapshotTask(deadTask.ID))
	assertTaskSnapshotUnchanged(t, "cancelled control", cancelSnap, h.snapshotTask(cancelTask.ID))

	mu.Lock()
	flakyHits := hitsByTask[flakyTask.ID.String()]
	mu.Unlock()
	if flakyHits < 2 {
		t.Fatalf("expected flaky task to be attempted at least twice, got %d hits", flakyHits)
	}
}

// TestReconciliationExecutionLockProtectionAndPoolAlignmentIntegration 验证对账的两类并发保护：
//  1. 持活跃 Execution Lock 的缺失任务在同批未持锁对照任务已恢复的对账轮次内不会被塞回延迟池，放锁后下一轮自动恢复；
//  2. 池中正式排期晚于 PG NextRunAt 时自动向后对齐 PG NextRunAt，且不覆盖延迟池中已有的排期分数。
func TestReconciliationExecutionLockProtectionAndPoolAlignmentIntegration(t *testing.T) {
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	ctx := context.Background()
	ep := h.createEndpoint("recon-lock-align", downstream.URL+"/ok", "", 5000)

	// 不启动 Relay：任务留在 outbox 不进延迟池，天然构成“池中缺失”的对账候选。
	dueAt := h.redisNow().Add(400 * time.Millisecond)
	lockedCode, lockedTask := h.createTaskWithDeliverAt(ep.ID, "recon-locked-1", &dueAt)
	if lockedCode != http.StatusAccepted {
		t.Fatalf("expected 202 for locked task, got %d", lockedCode)
	}
	controlCode, controlTask := h.createTaskWithDeliverAt(ep.ID, "recon-control-1", &dueAt)
	if controlCode != http.StatusAccepted {
		t.Fatalf("expected 202 for control task, got %d", controlCode)
	}
	alignCode, alignTask := h.createTaskWithDeliverAt(ep.ID, "recon-align-1", &dueAt)
	if alignCode != http.StatusAccepted {
		t.Fatalf("expected 202 for align task, got %d", alignCode)
	}

	// 持锁任务占住活跃 Execution Lock。
	lockToken, acquired, err := h.redisCli.AcquireExecutionLock(ctx, lockedTask.ID, 10*time.Second)
	if err != nil || !acquired {
		t.Fatalf("AcquireExecutionLock(locked) failed: acquired=%v err=%v", acquired, err)
	}
	t.Cleanup(func() {
		_ = h.redisCli.ReleaseExecutionLock(context.Background(), lockedTask.ID, lockToken)
	})

	// 对齐任务在池中持有比 PG NextRunAt 更晚的正式排期，模拟两边排期分叉。
	poolRunAt := h.redisNow().Add(2500 * time.Millisecond).Truncate(time.Millisecond)
	if err := h.redisCli.ScheduleDelayed(ctx, alignTask.ID, poolRunAt, 0); err != nil {
		t.Fatalf("ScheduleDelayed(align) failed: %v", err)
	}

	h.startReconciler(scheduler.ReconcilerConfig{
		Interval:        100 * time.Millisecond,
		Grace:           50 * time.Millisecond,
		BatchSize:       2,
		ErrorBackoffCap: 500 * time.Millisecond,
	})

	// 未持锁对照任务被补回延迟池，证明本轮已扫过持锁任务。
	waitUntil(t, 5*time.Second, "unlocked control task restored into delayed pool", func() bool {
		_, ok := h.delayedScore(controlTask.ID)
		return ok
	})
	// 持锁任务在对账轮次内不得被塞回延迟池。
	if _, exists := h.delayedScore(lockedTask.ID); exists {
		t.Fatalf("locked task %s must not be restored into delayed pool while lock held", lockedTask.ID)
	}

	// 池中排期晚于 PG NextRunAt：对账自动把 PG NextRunAt 向后对齐到池中分数。
	waitUntil(t, 5*time.Second, "align task next_run_at moves forward to pool score", func() bool {
		return h.snapshotTask(alignTask.ID).NextRunAt.Equal(poolRunAt)
	})
	// 对齐只改 PG 侧，不得覆盖延迟池中已有的排期分数。
	if score, ok := h.delayedScore(alignTask.ID); !ok || int64(score) != poolRunAt.UnixMilli() {
		t.Fatalf("pool score must stay at %d, got exists=%v score=%v", poolRunAt.UnixMilli(), ok, score)
	}

	// 释放执行锁后下一轮对账自动补回，随后转发消费全部 SUCCEEDED。
	if err := h.redisCli.ReleaseExecutionLock(ctx, lockedTask.ID, lockToken); err != nil {
		t.Fatalf("ReleaseExecutionLock(locked) failed: %v", err)
	}
	waitUntil(t, 5*time.Second, "locked task restored after lock release", func() bool {
		_, ok := h.delayedScore(lockedTask.ID)
		return ok
	})

	h.forwarderRunner.start()
	h.workerRunner.start()
	for _, task := range []taskResp{lockedTask, controlTask, alignTask} {
		finalTask := task
		waitUntil(t, defaultIntegrationWaitTime, "task delivers and succeeds after reconciliation", func() bool {
			return h.getTask(finalTask.ID).Status == string(domain.TaskStatusSucceeded)
		})
	}
}
