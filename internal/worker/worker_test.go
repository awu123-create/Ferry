package worker_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/worker"
)

func TestNewWorker_ConstructorValidation(t *testing.T) {
	if _, err := worker.NewWorker(zap.NewNop(), nil, newFakeTaskStore(), &fakeEndpointReader{}, newFakeLocker(), &fakeDelayedScheduler{}, &fakeSender{}, worker.Config{}); err == nil {
		t.Fatal("expected error when ReadyStream is nil")
	}
	if _, err := worker.NewWorker(zap.NewNop(), newFakeReadyStream(), newFakeTaskStore(), &fakeEndpointReader{}, newFakeLocker(), nil, &fakeSender{}, worker.Config{}); err == nil {
		t.Fatal("expected error when DelayedScheduler is nil")
	}
}

func TestWorker_ProcessDeliverySuccessLockOrderingAndAudit(t *testing.T) {
	ep, task := mustNewTaskFixture(t, true)
	stream := newFakeReadyStream()
	tasks := newFakeTaskStore()
	tasks.tasks[task.ID] = task
	locker := newFakeLocker()
	tasks.checkLockHeldFn = locker.isHeld
	endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}

	var gotReq domain.DeliveryRequest
	sender := &fakeSender{
		sendFn: func(_ context.Context, req domain.DeliveryRequest) domain.DeliveryResult {
			gotReq = req
			return domain.DeliveryResult{HTTPStatus: 200, DurationMs: 12, ErrorKind: domain.AttemptErrorNone}
		},
	}

	const lockGrace = 12 * time.Second
	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
		LockGrace: lockGrace,
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	lockHeldAtAck := true
	stream.onAck = func(id uuid.UUID) {
		lockHeldAtAck = locker.isHeld(id)
	}
	delivery := stream.newDelivery(task.ID)
	if err := w.ProcessDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("ProcessDelivery failed: %v", err)
	}

	// 验证写数据库时锁还拿着，但在调用 Ack 之前已经释放，并且按 Endpoint 实际超时续过期。
	if !tasks.lockHeldAtSave {
		t.Fatal("expected execution lock to remain held while SaveDeliveryOutcome executes")
	}
	if lockHeldAtAck {
		t.Fatal("expected execution lock released before delivery.Ack is called")
	}
	wantExtendTTL := time.Duration(ep.TimeoutMs)*time.Millisecond + lockGrace
	if locker.acquireTTL != 15*time.Second || locker.extendCount != 1 || locker.extendTTL != wantExtendTTL {
		t.Fatalf("unexpected lock TTLs: acquire=%v extend=%v (want %v) count=%d", locker.acquireTTL, locker.extendTTL, wantExtendTTL, locker.extendCount)
	}
	if locker.isHeld(task.ID) || locker.releaseCount != 1 {
		t.Fatalf("expected execution lock released after commit, held=%v releases=%d", locker.isHeld(task.ID), locker.releaseCount)
	}
	if gotReq.AttemptNo != 1 || string(gotReq.RawPayload) != string(task.Payload) {
		t.Fatalf("unexpected delivery request: %+v", gotReq)
	}
	saved := tasks.tasks[task.ID]
	if saved.Status != domain.TaskStatusSucceeded || saved.Attempt != 1 || len(tasks.attempts) != 1 {
		t.Fatalf("unexpected persisted task=%+v attempts=%d", saved, len(tasks.attempts))
	}
	if len(stream.acked) != 1 || stream.acked[0] != task.ID {
		t.Fatalf("expected delivery acknowledged, got %+v", stream.acked)
	}
}

func TestWorker_ProcessDeliveryNonRetryablePreDisabledAndLockContention(t *testing.T) {
	t.Run("non_retryable_400", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				return domain.DeliveryResult{HTTPStatus: 400, DurationMs: 4, ErrorKind: domain.AttemptErrorHTTP4xx, ErrorMessage: "HTTP 400"}
			},
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}
		saved := tasks.tasks[task.ID]
		if saved.Status != domain.TaskStatusDeadLetter || saved.Attempt != 1 || saved.LastError != domain.DeadLetterReasonNonRetryable4xx {
			t.Fatalf("unexpected task state after 400: %+v", saved)
		}
	})

	t.Run("disabled_endpoint", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, false)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}
		if sender.calls.Load() != 0 {
			t.Fatalf("expected 0 HTTP calls for disabled endpoint, got %d", sender.calls.Load())
		}
		if tasks.tasks[task.ID].Status != domain.TaskStatusDeadLetter || tasks.preDLQReasons[task.ID] != domain.DeadLetterReasonEndpointDisabled {
			t.Fatalf("expected pre-delivery DEAD_LETTER(ENDPOINT_DISABLED), got %+v", tasks.tasks[task.ID])
		}
	})

	t.Run("lock_contention_defers_and_transient_error_still_acks", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		locker.held[task.ID] = "other-worker"
		delayed := &fakeDelayedScheduler{}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{}

		const fallbackDelay = 3 * time.Second
		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			LockFallbackDelay: fallbackDelay,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}
		if sender.calls.Load() != 0 || len(stream.acked) != 1 {
			t.Fatalf("expected defer + ack on lock contention, calls=%d acked=%d", sender.calls.Load(), len(stream.acked))
		}
		if len(delayed.contended) != 1 || delayed.contended[0].taskID != task.ID || delayed.contended[0].fallbackDelay != fallbackDelay {
			t.Fatalf("expected DeferContendedTask called with fallback=%v, got %+v", fallbackDelay, delayed.contended)
		}

		// 非停机写 Redis 失败：错误原样上抛供 Worker.Run 打 Error 日志，同时 Ack 释放队头水位，
		// 防止整条分区提交水位冻死（任务由 PG Reconciler 60s 兜底补回）。
		delayed.deferErr = errors.New("redis down")
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err == nil {
			t.Fatal("expected error when DeferContendedTask fails")
		}
		if len(stream.acked) != 2 {
			t.Fatalf("expected 2 acks (contention + failed defer) to release watermark, acked=%d", len(stream.acked))
		}
	})

	t.Run("lock_contention_terminal_or_missing_task_skips_defer_and_acks", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		task.Status = domain.TaskStatusCancelled
		missingID := uuid.New()

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		locker.held[task.ID] = "cancel-api"
		locker.held[missingID] = "cancel-api"
		delayed := &fakeDelayedScheduler{}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			LockFallbackDelay: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		// 撞锁时先查 PG 读到 CANCELLED 或记录不存在：直接 Ack，0 次写延迟池。
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery(cancelled contention) failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(missingID)); err != nil {
			t.Fatalf("ProcessDelivery(missing contention) failed: %v", err)
		}
		if len(delayed.contended) != 0 || len(stream.acked) != 2 {
			t.Fatalf("expected 0 DeferContendedTask calls and 2 acks, contended=%+v acked=%d", delayed.contended, len(stream.acked))
		}
	})

	t.Run("early_arrival_requeues_releases_lock_before_ack_and_fails_without_ack", func(t *testing.T) {
		now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
		futureRunAt := now.Add(30 * time.Second)
		ep, task := mustNewTaskFixture(t, true)
		task.CreatedAt = now
		task.NextRunAt = futureRunAt
		task.DeadlineAt = futureRunAt.Add(time.Hour)

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		lockHeldAtAck := true
		stream.onAck = func(id uuid.UUID) {
			lockHeldAtAck = locker.isHeld(id)
		}
		delayed := &fakeDelayedScheduler{checkLockHeldFn: locker.isHeld}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery(early) failed: %v", err)
		}
		if sender.calls.Load() != 0 || len(stream.acked) != 1 {
			t.Fatalf("expected requeue + ack on early arrival, calls=%d acked=%d", sender.calls.Load(), len(stream.acked))
		}
		if len(delayed.scheduled) != 1 || delayed.scheduled[0].taskID != task.ID ||
			!delayed.scheduled[0].runAt.Equal(futureRunAt) || delayed.scheduled[0].minDelay != futureRunAt.Sub(now) {
			t.Fatalf("expected ScheduleDelayed(%s, %v, %v), got %+v", task.ID, futureRunAt, futureRunAt.Sub(now), delayed.scheduled)
		}
		if !delayed.lockHeldOnSchedule || lockHeldAtAck || locker.isHeld(task.ID) {
			t.Fatalf("expected lock held during ScheduleDelayed and released before Ack, heldDuring=%v heldAtAck=%v heldAfter=%v", delayed.lockHeldOnSchedule, lockHeldAtAck, locker.isHeld(task.ID))
		}

		// 早到写回延迟池失败：错误原样上抛并 Ack 释放队头水位，任务交由 PG Reconciler 兜底补回。
		delayed.scheduleErr = errors.New("redis down")
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err == nil {
			t.Fatal("expected error when ScheduleDelayed fails on early arrival")
		}
		if len(stream.acked) != 2 {
			t.Fatalf("expected 2 acks after transient ScheduleDelayed failure, acked=%d", len(stream.acked))
		}
	})
}

func TestWorker_RunGracefulDrainOnCancel(t *testing.T) {
	ep, task := mustNewTaskFixture(t, true)
	stream := newFakeReadyStream()
	tasks := newFakeTaskStore()
	tasks.tasks[task.ID] = task
	locker := newFakeLocker()
	endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}

	inFlightStarted := make(chan struct{})
	releaseHTTP := make(chan struct{})
	sender := &fakeSender{
		sendFn: func(ctx context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
			close(inFlightStarted)
			select {
			case <-releaseHTTP:
				return domain.DeliveryResult{HTTPStatus: 200, DurationMs: 50, ErrorKind: domain.AttemptErrorNone}
			case <-ctx.Done():
				return domain.DeliveryResult{ErrorKind: domain.AttemptErrorTimeout, ErrorMessage: ctx.Err().Error()}
			}
		},
	}

	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
		Concurrency:          4,
		LockGrace:            5 * time.Second,
		ShutdownDrainTimeout: 2 * time.Second,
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

	// 等在途 HTTP 真正进入发送阶段后触发 SIGTERM（cancel）。
	select {
	case <-inFlightStarted:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("timed out waiting for in-flight delivery to start")
	}

	if !w.Ready() {
		t.Fatal("expected Ready() == true while running")
	}

	cancel()

	// 取消后 /readyz 应立即变为 false，同时在途请求不被腰斩。
	deadline := time.Now().Add(time.Second)
	for w.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if w.Ready() {
		t.Fatal("expected Ready() == false immediately on shutdown")
	}

	// 放行在途 HTTP 响应，确认排空完成、状态落盘为 SUCCEEDED 且执行最终 CommitCompleted。
	close(releaseHTTP)

	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Worker.Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Worker.Run graceful exit")
	}

	tasks.mu.Lock()
	finalStatus := tasks.tasks[task.ID].Status
	tasks.mu.Unlock()
	if finalStatus != domain.TaskStatusSucceeded {
		t.Fatalf("expected in-flight task to finish SUCCEEDED during drain, got %s", finalStatus)
	}
	if stream.commitCount.Load() == 0 {
		t.Fatal("expected CommitCompleted called during graceful shutdown")
	}
	if locker.isHeld(task.ID) {
		t.Fatal("expected execution lock released before worker exit")
	}
}

func TestWorker_ProcessDeliveryReleaseLockOrderingAndFailureHandling(t *testing.T) {
	now := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	unlockErr := errors.New("redis unlock timeout")

	// 1. 覆盖全部 6 处正常结束出口：
	//    - 正常放锁时，必须严格先释放 Execution Lock 再调 Ack；
	//    - 业务已完成后放锁偶发失败时，同样先尝试放锁 1 次并记 Warn 交由锁 TTL 自然过期，随后照常返回 nil 并 Ack，避免卡死 Kafka 分区提交水位。
	branches := []struct {
		name  string
		setup func(tasks *fakeTaskStore, endpoints *fakeEndpointReader) uuid.UUID
	}{
		{
			name: "task_not_found",
			setup: func(_ *fakeTaskStore, _ *fakeEndpointReader) uuid.UUID {
				return uuid.New()
			},
		},
		{
			name: "endpoint_not_found",
			setup: func(tasks *fakeTaskStore, _ *fakeEndpointReader) uuid.UUID {
				_, task := mustNewTaskFixture(t, true)
				tasks.tasks[task.ID] = task
				return task.ID
			},
		},
		{
			name: "already_final",
			setup: func(tasks *fakeTaskStore, endpoints *fakeEndpointReader) uuid.UUID {
				ep, task := mustNewTaskFixture(t, true)
				task.Status = domain.TaskStatusSucceeded
				tasks.tasks[task.ID] = task
				endpoints.endpoints[ep.ID] = ep
				return task.ID
			},
		},
		{
			name: "early_arrival",
			setup: func(tasks *fakeTaskStore, endpoints *fakeEndpointReader) uuid.UUID {
				ep, task := mustNewTaskFixture(t, true)
				task.CreatedAt = now
				task.NextRunAt = now.Add(30 * time.Second)
				task.DeadlineAt = now.Add(time.Hour)
				tasks.tasks[task.ID] = task
				endpoints.endpoints[ep.ID] = ep
				return task.ID
			},
		},
		{
			name: "pre_delivery_dead_letter",
			setup: func(tasks *fakeTaskStore, endpoints *fakeEndpointReader) uuid.UUID {
				ep, task := mustNewTaskFixture(t, false)
				task.CreatedAt = now
				task.NextRunAt = now
				task.DeadlineAt = now.Add(time.Hour)
				tasks.tasks[task.ID] = task
				endpoints.endpoints[ep.ID] = ep
				return task.ID
			},
		},
		{
			name: "delivery_outcome_saved",
			setup: func(tasks *fakeTaskStore, endpoints *fakeEndpointReader) uuid.UUID {
				ep, task := mustNewTaskFixture(t, true)
				task.CreatedAt = now
				task.NextRunAt = now
				task.DeadlineAt = now.Add(time.Hour)
				tasks.tasks[task.ID] = task
				endpoints.endpoints[ep.ID] = ep
				return task.ID
			},
		},
	}

	for _, tc := range branches {
		t.Run("release_before_ack_"+tc.name, func(t *testing.T) {
			stream := newFakeReadyStream()
			tasks := newFakeTaskStore()
			endpoints := &fakeEndpointReader{endpoints: make(map[uuid.UUID]domain.Endpoint)}
			locker := newFakeLocker()
			delayed := &fakeDelayedScheduler{}
			sender := &fakeSender{}

			lockHeldAtAck := true
			releaseAttemptsAtAck := 0
			stream.onAck = func(id uuid.UUID) {
				lockHeldAtAck = locker.isHeld(id)
				locker.mu.Lock()
				releaseAttemptsAtAck = locker.releaseAttempts
				locker.mu.Unlock()
			}

			taskID := tc.setup(tasks, endpoints)
			w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
				Clock: func() time.Time { return now },
			})
			if err != nil {
				t.Fatalf("NewWorker failed: %v", err)
			}

			if err := w.ProcessDelivery(context.Background(), stream.newDelivery(taskID)); err != nil {
				t.Fatalf("ProcessDelivery failed: %v", err)
			}
			if lockHeldAtAck || releaseAttemptsAtAck != 1 {
				t.Fatalf("expected lock released strictly before Ack, heldAtAck=%v attemptsAtAck=%d", lockHeldAtAck, releaseAttemptsAtAck)
			}
			if len(stream.acked) != 1 || locker.releaseAttempts != 1 {
				t.Fatalf("expected 1 ack and 1 unlock attempt, acked=%d attempts=%d", len(stream.acked), locker.releaseAttempts)
			}
		})

		t.Run("release_failure_warns_and_acks_"+tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.WarnLevel)
			stream := newFakeReadyStream()
			tasks := newFakeTaskStore()
			endpoints := &fakeEndpointReader{endpoints: make(map[uuid.UUID]domain.Endpoint)}
			locker := newFakeLocker()
			locker.releaseErr = unlockErr
			delayed := &fakeDelayedScheduler{}
			sender := &fakeSender{}

			releaseAttemptsAtAck := 0
			stream.onAck = func(_ uuid.UUID) {
				locker.mu.Lock()
				releaseAttemptsAtAck = locker.releaseAttempts
				locker.mu.Unlock()
			}

			taskID := tc.setup(tasks, endpoints)
			w, err := worker.NewWorker(zap.New(core), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
				Clock: func() time.Time { return now },
			})
			if err != nil {
				t.Fatalf("NewWorker failed: %v", err)
			}

			if err := w.ProcessDelivery(context.Background(), stream.newDelivery(taskID)); err != nil {
				t.Fatalf("expected nil error when only cleanup unlock fails, got %v", err)
			}
			if len(stream.acked) != 1 || releaseAttemptsAtAck != 1 || locker.releaseAttempts != 1 {
				t.Fatalf("expected 1 unlock attempt before 1 ack, acked=%d attemptsAtAck=%d totalAttempts=%d", len(stream.acked), releaseAttemptsAtAck, locker.releaseAttempts)
			}
			if logs.FilterMessage("release execution lock failed; lock will expire by TTL").Len() != 1 {
				t.Fatalf("expected 1 Warn log for unlock failure, got %d entries", logs.Len())
			}
		})
	}

	// 2. 真正的业务步骤（如 GetTask）先报错，同时 defer 放锁也失败时：保留原始业务错误并 Ack 释放水位。
	t.Run("primary_error_preserved_and_acked_when_defer_unlock_also_fails", func(t *testing.T) {
		core, logs := observer.New(zapcore.WarnLevel)
		primaryErr := errors.New("pg connection reset")
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.getErr = primaryErr
		locker := newFakeLocker()
		locker.releaseErr = unlockErr

		w, err := worker.NewWorker(zap.New(core), stream, tasks, &fakeEndpointReader{}, locker, &fakeDelayedScheduler{}, &fakeSender{}, worker.Config{
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		err = w.ProcessDelivery(context.Background(), stream.newDelivery(uuid.New()))
		if !errors.Is(err, primaryErr) {
			t.Fatalf("expected primary GetTask error preserved, got %v", err)
		}
		if len(stream.acked) != 1 || locker.releaseAttempts != 1 {
			t.Fatalf("expected 1 ack releasing watermark and 1 defer unlock attempt, acked=%d attempts=%d", len(stream.acked), locker.releaseAttempts)
		}
		if logs.FilterMessage("release execution lock failed; lock will expire by TTL").Len() != 1 {
			t.Fatalf("expected 1 Warn log for defer unlock failure, got %d entries", logs.Len())
		}

		// 停机排空取消（ctx 已取消）下同样的报错：不 Ack，保留未提交位移交由 Kafka 重平衡重投。
		shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
		cancelShutdown()
		tasks.getErr = errors.New("pg gone during drain")
		err = w.ProcessDelivery(shutdownCtx, stream.newDelivery(uuid.New()))
		if err == nil || !strings.Contains(err.Error(), "pg gone during drain") {
			t.Fatalf("expected primary GetTask error preserved on shutdown cancel, got %v", err)
		}
		if len(stream.acked) != 1 {
			t.Fatalf("expected no additional ack on shutdown-cancelled failure, acked=%d", len(stream.acked))
		}
	})

	// 3. 内层处理发生 panic 时：单 defer 仍会先释放执行锁，且绝不推进外层 Ack。
	t.Run("panic_releases_lock_without_ack", func(t *testing.T) {
		ep, task := mustNewTaskFixture(t, true)
		task.CreatedAt = now
		task.NextRunAt = now
		task.DeadlineAt = now.Add(time.Hour)

		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		locker := newFakeLocker()
		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				panic("boom during outbound send")
			},
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, &fakeDelayedScheduler{}, sender, worker.Config{
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_ = w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID))
		}()

		if !panicked {
			t.Fatal("expected panic to propagate")
		}
		if locker.isHeld(task.ID) || locker.releaseCount != 1 {
			t.Fatalf("expected defer to release lock on panic, held=%v releases=%d", locker.isHeld(task.ID), locker.releaseCount)
		}
		if len(stream.acked) != 0 {
			t.Fatalf("expected 0 acks when panic occurs, got %d", len(stream.acked))
		}
	})
}

func TestWorker_ProcessDeliveryRetryScheduling(t *testing.T) {
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)

	newRetryableFixture := func(t *testing.T) (domain.Endpoint, domain.Task) {
		t.Helper()
		ep, err := domain.NewEndpoint(domain.NewEndpointParams{
			Name:      "retry-orders",
			TargetURL: "http://localhost:8081/webhook",
		}, now)
		if err != nil {
			t.Fatalf("NewEndpoint failed: %v", err)
		}
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: uuid.NewString(),
			RawPayload:     []byte(`{"k":1}`),
			MaxAttempts:    6,
			DefaultWindow:  time.Hour,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("NewTask failed: %v", err)
		}
		return ep, task
	}

	// 零头占比为 0 的退避：首次失败算出的 NextRunAt 可精确断言为 now + 5s。
	noJitterBackoff := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}

	retryableResult := domain.DeliveryResult{
		HTTPStatus:   500,
		DurationMs:   12,
		ErrorKind:    domain.AttemptErrorHTTP5xx,
		ErrorMessage: "HTTP 500",
	}

	t.Run("retrying_schedules_delayed_under_lock_then_releases_before_ack", func(t *testing.T) {
		ep, task := newRetryableFixture(t)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		delayed := &fakeDelayedScheduler{checkLockHeldFn: locker.isHeld}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				return retryableResult
			},
		}

		// 可变时钟：模拟 PG 写事务耗时 1200ms，验证剩余等待按事务提交完成后的时钟重算。
		current := now
		tasks.onSaveOutcome = func(_ context.Context) error {
			current = now.Add(1200 * time.Millisecond)
			return nil
		}

		lockHeldAtAck := true
		stream.onAck = func(id uuid.UUID) {
			lockHeldAtAck = locker.isHeld(id)
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			Clock:   func() time.Time { return current },
			Backoff: noJitterBackoff,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}

		wantNextRunAt := now.Add(5 * time.Second)
		if len(delayed.scheduled) != 1 || delayed.scheduled[0].taskID != task.ID ||
			!delayed.scheduled[0].runAt.Equal(wantNextRunAt) || delayed.scheduled[0].minDelay != 3800*time.Millisecond {
			t.Fatalf("expected ScheduleDelayed(%s, %v, 3.8s) with remaining wait recomputed after commit, got %+v", task.ID, wantNextRunAt, delayed.scheduled)
		}
		if !delayed.lockHeldOnSchedule || lockHeldAtAck || locker.isHeld(task.ID) {
			t.Fatalf("expected lock held during ScheduleDelayed and released before Ack, heldDuring=%v heldAtAck=%v heldAfter=%v", delayed.lockHeldOnSchedule, lockHeldAtAck, locker.isHeld(task.ID))
		}

		saved := tasks.tasks[task.ID]
		if saved.Status != domain.TaskStatusRetrying || saved.Attempt != 1 || !saved.NextRunAt.Equal(wantNextRunAt) || saved.LastError != "HTTP 500" {
			t.Fatalf("unexpected persisted retrying task: %+v", saved)
		}
		if len(stream.acked) != 1 || stream.acked[0] != task.ID {
			t.Fatalf("expected delivery acknowledged, got %+v", stream.acked)
		}
	})

	t.Run("cas_miss_skips_delayed_scheduling", func(t *testing.T) {
		ep, task := newRetryableFixture(t)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		// 模拟并发取消：SaveDeliveryOutcome 执行时任务已被并发迁移终态，CAS 未命中。
		tasks.onSaveOutcome = func(_ context.Context) error {
			tasks.mu.Lock()
			current := tasks.tasks[task.ID]
			current.Status = domain.TaskStatusCancelled
			tasks.tasks[task.ID] = current
			tasks.mu.Unlock()
			return nil
		}
		locker := newFakeLocker()
		delayed := &fakeDelayedScheduler{}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				return retryableResult
			},
		}

		w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			Clock:   func() time.Time { return now },
			Backoff: noJitterBackoff,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("ProcessDelivery failed: %v", err)
		}
		if len(delayed.scheduled) != 0 {
			t.Fatalf("expected no ScheduleDelayed on CAS miss, got %+v", delayed.scheduled)
		}
		if len(stream.acked) != 1 || locker.isHeld(task.ID) {
			t.Fatalf("expected ack and released lock on CAS miss, acked=%d held=%v", len(stream.acked), locker.isHeld(task.ID))
		}
		if len(tasks.attempts) != 1 {
			t.Fatalf("expected delivery attempt audit preserved on CAS miss, got %d attempts", len(tasks.attempts))
		}
	})

	t.Run("schedule_delayed_failure_warns_and_still_acks", func(t *testing.T) {
		ep, task := newRetryableFixture(t)
		core, logs := observer.New(zapcore.WarnLevel)
		stream := newFakeReadyStream()
		tasks := newFakeTaskStore()
		tasks.tasks[task.ID] = task
		locker := newFakeLocker()
		delayed := &fakeDelayedScheduler{scheduleErr: errors.New("redis down")}
		endpoints := &fakeEndpointReader{endpoints: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		sender := &fakeSender{
			sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
				return retryableResult
			},
		}

		lockHeldAtAck := true
		stream.onAck = func(id uuid.UUID) {
			lockHeldAtAck = locker.isHeld(id)
		}

		w, err := worker.NewWorker(zap.New(core), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
			Clock:   func() time.Time { return now },
			Backoff: noJitterBackoff,
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
			t.Fatalf("expected nil error when ScheduleDelayed fails, got %v", err)
		}
		if logs.FilterMessage("schedule retrying task to delayed pool failed; reconciliation will recover").Len() != 1 {
			t.Fatalf("expected 1 Warn log for ScheduleDelayed failure, got %d entries", logs.Len())
		}
		if lockHeldAtAck || locker.isHeld(task.ID) || len(stream.acked) != 1 {
			t.Fatalf("expected lock released and delivery acked, heldAtAck=%v heldAfter=%v acked=%d", lockHeldAtAck, locker.isHeld(task.ID), len(stream.acked))
		}
		saved := tasks.tasks[task.ID]
		if saved.Status != domain.TaskStatusRetrying {
			t.Fatalf("expected PG RETRYING state preserved when Redis write fails, got %s", saved.Status)
		}
	})
}

func TestNewWorker_BackoffDefaultAndValidation(t *testing.T) {
	t.Run("zero_backoff_fills_default", func(t *testing.T) {
		w, err := worker.NewWorker(zap.NewNop(), newFakeReadyStream(), newFakeTaskStore(), &fakeEndpointReader{}, newFakeLocker(), &fakeDelayedScheduler{}, &fakeSender{}, worker.Config{})
		if err != nil {
			t.Fatalf("NewWorker with zero backoff failed: %v", err)
		}
		if w == nil {
			t.Fatal("expected worker instance")
		}
	})

	t.Run("invalid_backoff_rejected", func(t *testing.T) {
		bad := domain.BackoffPolicy{Base: 500 * time.Microsecond, Multiplier: 5, Cap: time.Minute}
		if _, err := worker.NewWorker(zap.NewNop(), newFakeReadyStream(), newFakeTaskStore(), &fakeEndpointReader{}, newFakeLocker(), &fakeDelayedScheduler{}, &fakeSender{}, worker.Config{Backoff: bad}); err == nil {
			t.Fatal("expected error for invalid backoff policy")
		}
	})
}

func TestWorker_ZeroConfigBackoffFallsBackToConfigDefaults(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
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
	sender := &fakeSender{
		sendFn: func(_ context.Context, _ domain.DeliveryRequest) domain.DeliveryResult {
			return domain.DeliveryResult{HTTPStatus: 500, DurationMs: 8, ErrorKind: domain.AttemptErrorHTTP5xx, ErrorMessage: "HTTP 500"}
		},
	}

	// Config{} 零值退避：构造时回退 config 包默认参数（5s 档位、0.1 比例零头封顶 30s），
	// 首次失败的重试间隔应落在 [4.5s, 5.5s) 而不是零值非法或固定值。
	w, err := worker.NewWorker(zap.NewNop(), stream, tasks, endpoints, locker, delayed, sender, worker.Config{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewWorker with zero backoff failed: %v", err)
	}
	if err := w.ProcessDelivery(context.Background(), stream.newDelivery(task.ID)); err != nil {
		t.Fatalf("ProcessDelivery failed: %v", err)
	}

	if len(delayed.scheduled) != 1 {
		t.Fatalf("expected 1 ScheduleDelayed call, got %+v", delayed.scheduled)
	}
	gotDelay := delayed.scheduled[0].runAt.Sub(now)
	if gotDelay < 4500*time.Millisecond || gotDelay >= 5500*time.Millisecond {
		t.Fatalf("expected default backoff delay in [4.5s, 5.5s), got %v", gotDelay)
	}
}
