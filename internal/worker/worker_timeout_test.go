package worker_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/worker"
)

func TestWorker_PreExtendStepsAndContentionShareInitialLockDeadline(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	t.Run("early_arrival_shares_pre_extend_deadline_below_15s_lock", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		task.CreatedAt = now
		task.NextRunAt = now.Add(30 * time.Second)
		task.DeadlineAt = now.Add(time.Hour)

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		delayed := &fakeDelayedScheduler{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, &fakeSender{}, worker.Config{
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		start := time.Now()
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery(early) failed: %v", err)
		}
		after := time.Now()

		if !locker.acquireHasDeadline || !tasks.getHasDeadline || !endpoints.getHasDeadline || !delayed.scheduleHasDeadline || !locker.releaseHasDeadline {
			t.Fatalf("expected deadlines on all pre-extend steps: acquire=%v getTask=%v getEp=%v sched=%v release=%v",
				locker.acquireHasDeadline, tasks.getHasDeadline, endpoints.getHasDeadline, delayed.scheduleHasDeadline, locker.releaseHasDeadline)
		}
		if !locker.acquireDeadline.Equal(tasks.getDeadline) ||
			!tasks.getDeadline.Equal(endpoints.getDeadline) ||
			!endpoints.getDeadline.Equal(delayed.scheduleDeadline) {
			t.Fatalf("expected pre-extend steps to share exact deadline: acquire=%v getTask=%v getEp=%v sched=%v",
				locker.acquireDeadline, tasks.getDeadline, endpoints.getDeadline, delayed.scheduleDeadline)
		}
		if !locker.acquireDeadline.After(after) {
			t.Fatalf("expected positive remaining pre-extend budget, got %v", locker.acquireDeadline)
		}
		// 共享截止时间严格小于实际申请的锁租期 acquireTTL，不越过 Redis 侧租约。
		if !locker.acquireDeadline.Before(start.Add(locker.acquireTTL)) {
			t.Fatalf("expected pre-extend deadline strictly below acquireTTL %v, got %v",
				locker.acquireTTL, locker.acquireDeadline)
		}
		if locker.releaseDeadline.After(locker.acquireDeadline) {
			t.Fatalf("expected release deadline (%v) <= pre-extend deadline (%v)", locker.releaseDeadline, locker.acquireDeadline)
		}
	})

	t.Run("contention_path_bounds_pg_and_redis_with_shared_deadline", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		locker.held[task.ID] = "other-worker"
		delayed := &fakeDelayedScheduler{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, &fakeSender{}, worker.Config{
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		start := time.Now()
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery(contention) failed: %v", err)
		}
		after := time.Now()
		if !locker.acquireHasDeadline || !tasks.getHasDeadline || !delayed.deferHasDeadline {
			t.Fatalf("expected bounded deadlines on contention path: acquire=%v getTask=%v defer=%v",
				locker.acquireHasDeadline, tasks.getHasDeadline, delayed.deferHasDeadline)
		}
		if !locker.acquireDeadline.Equal(tasks.getDeadline) || !tasks.getDeadline.Equal(delayed.deferDeadline) {
			t.Fatalf("expected contention steps to share exact deadline: acquire=%v getTask=%v defer=%v",
				locker.acquireDeadline, tasks.getDeadline, delayed.deferDeadline)
		}
		if !locker.acquireDeadline.After(after) {
			t.Fatalf("expected positive remaining contention budget, got %v", locker.acquireDeadline)
		}
		if !locker.acquireDeadline.Before(start.Add(locker.acquireTTL)) {
			t.Fatalf("expected contention deadline strictly below acquireTTL %v, got %v",
				locker.acquireTTL, locker.acquireDeadline)
		}
	})
}

func TestWorker_PostExtendSharedBudgetPreservesEndpointTimeoutAndCapsSlowSave(t *testing.T) {
	t.Run("max_60s_endpoint_not_truncated_and_extend_keeps_tighter_pre_deadline", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		ep.TimeoutMs = domain.MaxEndpointTimeoutMs // 60s

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()

		var sendDeadline time.Time
		var sendHasDeadline bool
		sender := &fakeSender{
			sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				sendDeadline, sendHasDeadline = ctx.Deadline()
				return domain.DeliveryResult{HTTPStatus: 200, DurationMs: 10, ErrorKind: domain.AttemptErrorNone}
			},
		}

		const lockGrace = 15 * time.Second
		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: lockGrace,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		start := time.Now()
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}
		after := time.Now()

		if !locker.extendHasDeadline || !sendHasDeadline || !tasks.saveOutcomeHasDeadline || !locker.releaseHasDeadline {
			t.Fatalf("expected deadlines on extend & post-extend steps: extend=%v send=%v save=%v release=%v",
				locker.extendHasDeadline, sendHasDeadline, tasks.saveOutcomeHasDeadline, locker.releaseHasDeadline)
		}
		// postBudget 宽于 preBudget：ExtendExecutionLock 必须沿用更紧的 preDeadline。
		if !locker.extendDeadline.Equal(locker.acquireDeadline) {
			t.Fatalf("expected ExtendExecutionLock to keep tighter preDeadline %v, got %v",
				locker.acquireDeadline, locker.extendDeadline)
		}
		if !sendDeadline.Equal(tasks.saveOutcomeDeadline) {
			t.Fatalf("expected Send and SaveDeliveryOutcome to share exact post-extend deadline: send=%v save=%v",
				sendDeadline, tasks.saveOutcomeDeadline)
		}
		epTimeout := time.Duration(ep.TimeoutMs) * time.Millisecond
		// Send 与 SaveDeliveryOutcome 共享的预算不得截断合法慢端点（> start + epTimeout），
		// 也严格小于实际续期申请的锁租期 extendTTL（< after + extendTTL），不越过 Redis 侧租约。
		if !sendDeadline.After(start.Add(epTimeout)) {
			t.Fatalf("expected post-extend budget to keep full endpoint timeout %v, got %v", epTimeout, sendDeadline.Sub(start))
		}
		if !sendDeadline.Before(after.Add(locker.extendTTL)) {
			t.Fatalf("expected post-extend budget strictly below extendTTL %v, got %v", locker.extendTTL, sendDeadline.Sub(after))
		}
		// 收尾放锁预算必须严格短于锁租期预算，不得拖满整段锁时间。
		if !locker.releaseDeadline.After(after) || !locker.releaseDeadline.Before(sendDeadline) {
			t.Fatalf("expected release lock capped strictly between now and lock budget, got %v", locker.releaseDeadline.Sub(after))
		}
	})

	t.Run("short_lock_grace_clamps_extend_and_aborts_slow_save_before_lock_expiry", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		ep.TimeoutMs = domain.MinEndpointTimeoutMs // 100ms

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()

		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				time.Sleep(50 * time.Millisecond)
				return domain.DeliveryResult{HTTPStatus: 200, DurationMs: 50, ErrorKind: domain.AttemptErrorNone}
			},
		}
		tasks.onSaveOutcome = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				return errors.New("save outcome ctx was not cancelled before lock expiry")
			}
		}

		const lockGrace = 80 * time.Millisecond // deliveryLockTTL = 180ms, postBudget = 160ms，短于续期前窗口
		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: lockGrace,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		start := time.Now()
		err = w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID))
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected SaveDeliveryOutcome cancelled by context.DeadlineExceeded, got %v", err)
		}
		// postBudget(160ms) 短于续期前窗口：ExtendExecutionLock 与 SaveDeliveryOutcome 共享更紧的 postDeadline。
		if !locker.extendHasDeadline || !locker.extendDeadline.Equal(tasks.saveOutcomeDeadline) {
			t.Fatalf("expected ExtendExecutionLock clamped to tighter postDeadline: extend=%v save=%v",
				locker.extendDeadline, tasks.saveOutcomeDeadline)
		}
		if elapsed >= 600*time.Millisecond {
			t.Fatalf("expected slow save aborted promptly at postBudget (160ms), took %v", elapsed)
		}
		// 非停机的基础设施报错：内层 defer 先放锁，随后 Ack 释放队头水位，错误原样上抛。
		if len(stream.acked) != 1 {
			t.Fatalf("expected 1 ack releasing watermark when SaveDeliveryOutcome timed out, acked=%d", len(stream.acked))
		}
	})

	t.Run("stalled_extend_cancelled_by_tighter_post_deadline", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		ep.TimeoutMs = domain.MinEndpointTimeoutMs // 100ms

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		locker.onExtend = func(ctx context.Context) (bool, error) {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(time.Second):
				return false, errors.New("extend ctx was not cancelled by tighter postDeadline")
			}
		}
		sender := &fakeSender{}

		// postBudget = 100ms + 60ms = 160ms，远短于续期前窗口：卡死的续期不得阻塞整段初始锁时间。
		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: 80 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		start := time.Now()
		err = w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID))
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected stalled ExtendExecutionLock cancelled by context.DeadlineExceeded, got %v", err)
		}
		if elapsed >= 600*time.Millisecond {
			t.Fatalf("expected stalled ExtendExecutionLock aborted at postDeadline (160ms), took %v", elapsed)
		}
		if sender.calls.Load() != 0 {
			t.Fatalf("expected 0 HTTP send calls after cancelled extend, got %d", sender.calls.Load())
		}
	})

	t.Run("exhausted_post_budget_during_extend_skips_http_send", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		ep.TimeoutMs = domain.MinEndpointTimeoutMs // 100ms

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		locker.onExtend = func(_ context.Context) (bool, error) {
			// 模拟 Redis 响应在 postDeadline（130ms）已过瞬间刚返回成功：postCtx.Err() 兜底拦截，绝不再发起出站 HTTP。
			time.Sleep(160 * time.Millisecond)
			return true, nil
		}
		sender := &fakeSender{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		err = w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded when post budget exhausted during extend, got %v", err)
		}
		if sender.calls.Load() != 0 {
			t.Fatalf("expected 0 HTTP send calls after exhausted lock budget, got %d", sender.calls.Load())
		}
	})

	t.Run("shutdown_cancel_caps_release_lock_to_lock_release_timeout", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		ep.TimeoutMs = domain.MaxEndpointTimeoutMs // 长超时慢端点，锁预算远宽于续期前窗口

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()

		drainCtx, cancelDrain := context.WithCancel(t.Context())
		var cancelledAt time.Time
		sender := &fakeSender{
			sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				cancelledAt = time.Now()
				cancelDrain()
				<-ctx.Done()
				return domain.DeliveryResult{ErrorKind: domain.AttemptErrorTimeout, ErrorMessage: ctx.Err().Error()}
			},
		}
		// 停机排空取消打断慢 HTTP 后，SaveDeliveryOutcome 收到未取消的 lockCtx（ctx.Err() == nil）
		// 正常落库保留 task_attempts 审计记录并排入延迟池。
		var saveCtxErr error
		tasks.onSaveOutcome = func(ctx context.Context) error {
			saveCtxErr = ctx.Err()
			return nil
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: 15 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		if err := w.ProcessDelivery(drainCtx, stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("expected nil error when settlement completes under uncanceled lockCtx, got %v", err)
		}
		if saveCtxErr != nil {
			t.Fatalf("expected SaveDeliveryOutcome to receive uncanceled lockCtx after drain cancel, got %v", saveCtxErr)
		}
		if len(stream.acked) != 1 {
			t.Fatalf("expected 1 ack after post-shutdown settlement, acked=%d", len(stream.acked))
		}
		if len(tasks.attempts) != 1 {
			t.Fatalf("expected 1 delivery attempt audit preserved, got %d", len(tasks.attempts))
		}
		if locker.releaseCtxErr != nil {
			t.Fatalf("expected defer ReleaseExecutionLock to use non-cancelled ctx on shutdown, got %v", locker.releaseCtxErr)
		}
		// 停机后收尾放锁预算必须为正且远短于续期前窗口，不得拖满整段锁租期。
		if !locker.releaseDeadline.After(cancelledAt) {
			t.Fatalf("expected positive release budget after shutdown cancel, got %v", locker.releaseDeadline.Sub(cancelledAt))
		}
		if !locker.releaseDeadline.Before(locker.extendDeadline) {
			t.Fatalf("expected shutdown release deadline %v capped well below pre-extend deadline %v",
				locker.releaseDeadline, locker.extendDeadline)
		}
	})

	t.Run("shutdown_cancel_during_extend_aborts_before_send_without_burning_attempt", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		task.MaxAttempts = 1 // 末次尝试：若误入 Send/RecordOutcome 会直接误判 DEAD_LETTER 并 Ack

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		sender := &fakeSender{}

		drainCtx, cancelDrain := context.WithCancel(t.Context())
		locker.onExtend = func(_ context.Context) (bool, error) {
			// 模拟 ExtendExecutionLock 刚收到 Redis 成功响应的瞬间触发排空取消：
			// 此时尚未发出任何 HTTP 请求，必须直接中止放锁且不消耗 attempt、不 Ack。
			cancelDrain()
			return true, nil
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			LockGrace: 15 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		err = w.ProcessDelivery(drainCtx, stream.newDelivery(task.ID))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled when drain cancels before HTTP send, got %v", err)
		}
		if sender.calls.Load() != 0 {
			t.Fatalf("expected 0 HTTP send calls after pre-send drain cancel, got %d", sender.calls.Load())
		}
		if len(tasks.attempts) != 0 {
			t.Fatalf("expected 0 fake task_attempts recorded, got %d", len(tasks.attempts))
		}
		if saved := tasks.tasks[task.ID]; saved.Status != domain.TaskStatusPending || saved.Attempt != 0 {
			t.Fatalf("expected task untouched in PENDING(attempt=0), got %+v", saved)
		}
		if len(stream.acked) != 0 {
			t.Fatalf("expected 0 acks so rebalance redelivers unsent task, acked=%d", len(stream.acked))
		}
		if locker.isHeld(task.ID) {
			t.Fatal("expected execution lock released before returning")
		}
	})
}

func TestWorker_RetryingScheduleSharesPostExtendDeadline(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ep, task := mustNewTaskFixture(t, true)
	task.MaxAttempts = 6
	task.CreatedAt = now
	task.NextRunAt = now
	task.DeadlineAt = now.Add(time.Hour)

	stream := newFakeReadyStream()
	tasks := newFakeTaskStore()
	tasks.tasks[task.ID] = task
	endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
	locker := newFakeLocker()
	delayed := &fakeDelayedScheduler{}

	var sendDeadline time.Time
	var sendHasDeadline bool
	sender := &fakeSender{
		sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
			sendDeadline, sendHasDeadline = ctx.Deadline()
			return domain.DeliveryResult{HTTPStatus: 500, DurationMs: 10, ErrorKind: domain.AttemptErrorHTTP5xx, ErrorMessage: "HTTP 500"}
		},
	}

	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
		Clock:   func() time.Time { return now },
		Backoff: domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute},
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
		t.Fatalf("ProcessDelivery failed: %v", err)
	}

	// RETRYING 路径下 ScheduleDelayed 必须与 Send、SaveDeliveryOutcome 共享同一个 postCtx 锁超时预算。
	if !sendHasDeadline || !tasks.saveOutcomeHasDeadline || !delayed.scheduleHasDeadline {
		t.Fatalf("expected deadlines on send, save and schedule: send=%v save=%v sched=%v",
			sendHasDeadline, tasks.saveOutcomeHasDeadline, delayed.scheduleHasDeadline)
	}
	if !sendDeadline.Equal(tasks.saveOutcomeDeadline) || !sendDeadline.Equal(delayed.scheduleDeadline) {
		t.Fatalf("expected shared post-extend deadline: send=%v save=%v sched=%v",
			sendDeadline, tasks.saveOutcomeDeadline, delayed.scheduleDeadline)
	}
}

func TestWorker_ShutdownCancelledSettlementErrorKeepsOffsetUnacked(t *testing.T) {
	ep, task := mustNewTaskFixture(t, true)
	ep.TimeoutMs = domain.MaxEndpointTimeoutMs // 长超时慢端点，锁预算远宽于续期前窗口

	stream := newFakeReadyStream()
	tasks := newFakeTaskStore()
	tasks.tasks[task.ID] = task
	endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
	locker := newFakeLocker()

	drainCtx, cancelDrain := context.WithCancel(t.Context())
	sender := &fakeSender{
		sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
			cancelDrain()
			<-ctx.Done()
			return domain.DeliveryResult{ErrorKind: domain.AttemptErrorTimeout, ErrorMessage: ctx.Err().Error()}
		},
	}
	// 停机取消后内部结算自身仍报错：不 Ack，保留未提交位移交由 Kafka Rebalance 重投。
	tasks.onSaveOutcome = func(_ context.Context) error {
		return errors.New("pg gone during drain")
	}

	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
		LockGrace: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	err = w.ProcessDelivery(drainCtx, stream.newDelivery(task.ID))
	if err == nil || !strings.Contains(err.Error(), "pg gone during drain") {
		t.Fatalf("expected settlement error preserved on shutdown cancel, got %v", err)
	}
	if len(stream.acked) != 0 {
		t.Fatalf("expected 0 acks on shutdown-cancelled settlement error, acked=%d", len(stream.acked))
	}
	if locker.releaseAttempts != 1 {
		t.Fatalf("expected defer unlock attempt before returning error, attempts=%d", locker.releaseAttempts)
	}
}

func TestWorker_RunDrainTimeoutInterruptsSlowRequestButPreservesAudit(t *testing.T) {
	ep, task := mustNewTaskFixture(t, true)
	task.MaxAttempts = 6
	task.CreatedAt = time.Now().UTC()
	task.NextRunAt = time.Now().UTC()
	task.DeadlineAt = task.NextRunAt.Add(time.Hour)

	stream := newFakeReadyStream()
	tasks := newFakeTaskStore()
	tasks.tasks[task.ID] = task
	endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
	locker := newFakeLocker()

	// 慢 HTTP 超过排空上限：排空取消打断出站请求，但内部结算用未取消的 lockCtx 正常落库。
	sendStarted := make(chan struct{})
	sender := &fakeSender{
		sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
			close(sendStarted)
			<-ctx.Done()
			return domain.DeliveryResult{ErrorKind: domain.AttemptErrorTimeout, ErrorMessage: ctx.Err().Error()}
		},
	}

	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
		Concurrency:          2,
		LockGrace:            5 * time.Second,
		ShutdownDrainTimeout: 150 * time.Millisecond,
		Backoff:              domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute},
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- w.Run(ctx)
	}()
	stream.pollCh <- []domain.ReadyDelivery{stream.newDelivery(task.ID)}

	// 等在途 HTTP 真正进入发送阶段后触发 SIGTERM（cancel），排空 150ms 上限内无法完成。
	select {
	case <-sendStarted:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("timed out waiting for in-flight delivery to start")
	}
	cancel()

	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Worker.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Worker.Run drain-timeout exit")
	}
	cancel()

	// 排空超时打断慢请求后完整保留 task_attempts 审计记录并推进 RETRYING，最后 Ack 推进水位。
	if len(tasks.attempts) != 1 {
		t.Fatalf("expected 1 delivery attempt audit preserved across drain timeout, got %d", len(tasks.attempts))
	}
	if saved := tasks.tasks[task.ID]; saved.Status != domain.TaskStatusRetrying || saved.Attempt != 1 {
		t.Fatalf("expected RETRYING task persisted across drain timeout, got %+v", saved)
	}
	if len(stream.acked) != 1 {
		t.Fatalf("expected 1 ack after drain-timeout settlement, acked=%d", len(stream.acked))
	}
	if locker.isHeld(task.ID) {
		t.Fatal("expected execution lock released before worker exit")
	}
}
