package pg_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestStore_CreateTaskIdempotentConcurrencyAndRawByteFidelity(t *testing.T) {
	store := openIsolatedStore(t)
	ctx := context.Background()
	ep := mustCreateTestEndpoint(t, store, "payments")

	rawPayload := []byte(`{"z":  1,   "a": "raw-bytes"}`)
	headers := map[string]string{"X-Trace-ID": "trace-001"}

	const workers = 8
	startCh := make(chan struct{})
	results := make([]domain.CreateTaskResult, workers)
	errs := make([]error, workers)

	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			task, err := domain.NewTask(domain.NewTaskParams{
				Endpoint:       ep,
				IdempotencyKey: "idem-concurrent-1",
				RawPayload:     rawPayload,
				Headers:        headers,
				MaxAttempts:    1,
				DefaultWindow:  time.Hour,
				Now:            time.Now().UTC(),
			})
			if err != nil {
				errs[idx] = err
				return
			}
			<-startCh
			results[idx], errs[idx] = store.CreateTaskIdempotent(ctx, task)
		}(i)
	}
	close(startCh)
	wg.Wait()

	var createdCount int
	var firstID uuid.UUID
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d CreateTaskIdempotent failed: %v", i, errs[i])
		}
		if results[i].Created {
			createdCount++
		}
		if firstID == uuid.Nil {
			firstID = results[i].Task.ID
		} else if results[i].Task.ID != firstID {
			t.Fatalf("expected all concurrent callers to observe task %s, got %s", firstID, results[i].Task.ID)
		}
	}
	if createdCount != 1 {
		t.Fatalf("expected exactly 1 created task under concurrency, got %d", createdCount)
	}

	// 验证 PostgreSQL BYTEA 原样保存原始载荷字节，不重排 JSON 键和空白符。
	loaded, err := store.GetTask(ctx, firstID)
	if err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if !bytes.Equal(loaded.Payload, rawPayload) {
		t.Fatalf("raw payload corrupted in PG: got %q want %q", loaded.Payload, rawPayload)
	}
	if loaded.Headers["X-Trace-ID"] != "trace-001" {
		t.Fatalf("unexpected persisted headers: %+v", loaded.Headers)
	}

	// 同键异载荷与同键异 header 均应返回 ErrIdempotencyConflict。
	diffPayloadTask, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "idem-concurrent-1",
		RawPayload:     []byte(`{"z":1,"a":"different"}`),
		Headers:        headers,
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, diffPayloadTask); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict for different payload, got %v", err)
	}

	diffHeaderTask, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "idem-concurrent-1",
		RawPayload:     rawPayload,
		Headers:        map[string]string{"X-Trace-ID": "trace-002"},
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, diffHeaderTask); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict for different headers, got %v", err)
	}
}

func TestStore_SaveDeliveryOutcomeCASAndAuditPreservation(t *testing.T) {
	store := openIsolatedStore(t)
	ctx := context.Background()
	ep := mustCreateTestEndpoint(t, store, "orders")

	// 场景 1：正常投递成功，单事务落盘 SUCCEEDED 与 task_attempts 审计行。
	taskOK, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "cas-ok",
		RawPayload:     []byte(`{"ok":true}`),
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, taskOK); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}

	shapedBackoff := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}
	transitionOK, err := taskOK.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:      200,
		DurationMs:      15,
		ErrorKind:       domain.AttemptErrorNone,
		ResponseSnippet: "accepted",
	}, shapedBackoff, time.Now().UTC())
	if err != nil {
		t.Fatalf("RecordOutcome failed: %v", err)
	}
	applied, err := store.SaveDeliveryOutcome(ctx, 0, 0, taskOK, transitionOK.Attempt)
	if err != nil || !applied {
		t.Fatalf("expected CAS applied=true err=nil, got applied=%v err=%v", applied, err)
	}

	gotOK, err := store.GetTask(ctx, taskOK.ID)
	if err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if gotOK.Status != domain.TaskStatusSucceeded || gotOK.Attempt != 1 || gotOK.CompletedAt == nil {
		t.Fatalf("unexpected persisted task after success: %+v", gotOK)
	}
	attemptsOK, err := store.ListDeliveryAttempts(ctx, taskOK.ID)
	if err != nil || len(attemptsOK) != 1 || attemptsOK[0].HTTPStatus != 200 || attemptsOK[0].ResponseSnippet != "accepted" {
		t.Fatalf("unexpected persisted attempts: %+v err=%v", attemptsOK, err)
	}

	// 场景 2：可重试 500 失败迁移 RETRYING，单事务原子落盘状态、attempt、退避后的 next_run_at 与 last_error 及审计行。
	taskRetry, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "cas-retry",
		RawPayload:     []byte(`{"retry":1}`),
		MaxAttempts:    6,
		DefaultWindow:  time.Hour,
		Now:            time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, taskRetry); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}

	// 零头占比为 0 的退避：next_run_at 可精确断言为 now + 5s。
	noJitter := shapedBackoff
	noJitter.JitterRatio = 0
	noJitter.JitterCap = 0
	// 对齐 PostgreSQL TIMESTAMPTZ 微秒精度，避免 Linux 纳秒级 time.Now() 往返落库后产生亚微秒尾差。
	outcomeAt := time.Now().UTC().Truncate(time.Microsecond)
	transitionRetry, err := taskRetry.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:   500,
		DurationMs:   20,
		ErrorKind:    domain.AttemptErrorHTTP5xx,
		ErrorMessage: "HTTP 500",
	}, noJitter, outcomeAt)
	if err != nil {
		t.Fatalf("RecordOutcome failed: %v", err)
	}
	appliedRetry, err := store.SaveDeliveryOutcome(ctx, 0, 0, taskRetry, transitionRetry.Attempt)
	if err != nil || !appliedRetry {
		t.Fatalf("expected retrying CAS applied=true err=nil, got applied=%v err=%v", appliedRetry, err)
	}

	gotRetry, err := store.GetTask(ctx, taskRetry.ID)
	if err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if gotRetry.Status != domain.TaskStatusRetrying || gotRetry.Attempt != 1 {
		t.Fatalf("unexpected persisted retrying task: %+v", gotRetry)
	}
	if !gotRetry.NextRunAt.Equal(outcomeAt.Add(5 * time.Second)) {
		t.Fatalf("expected next_run_at = outcome_at + 5s, got %v", gotRetry.NextRunAt)
	}
	if gotRetry.LastError != "HTTP 500" {
		t.Fatalf("expected last_error preserved, got %q", gotRetry.LastError)
	}
	attemptsRetry, err := store.ListDeliveryAttempts(ctx, taskRetry.ID)
	if err != nil || len(attemptsRetry) != 1 || attemptsRetry[0].ErrorKind != domain.AttemptErrorHTTP5xx {
		t.Fatalf("unexpected persisted retrying attempts: %+v err=%v", attemptsRetry, err)
	}

	// 场景 3：并发取消先将任务置为 CANCELLED，随后 Worker 结算 CAS 未命中时不得覆盖终态，但必须保留真实投递审计行。
	taskRace, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "cas-race",
		RawPayload:     []byte(`{"race":1}`),
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, taskRace); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}

	cancelled, err := store.CancelTask(ctx, taskRace.ID, time.Now().UTC())
	if err != nil || cancelled.Status != domain.TaskStatusCancelled {
		t.Fatalf("expected CANCELLED, got %+v err=%v", cancelled, err)
	}

	// 再次取消终态任务应返回 ErrTaskNotCancellable。
	if _, err := store.CancelTask(ctx, taskRace.ID, time.Now().UTC()); !errors.Is(err, domain.ErrTaskNotCancellable) {
		t.Fatalf("expected ErrTaskNotCancellable on second cancel, got %v", err)
	}

	transitionRace, err := taskRace.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:      200,
		DurationMs:      30,
		ErrorKind:       domain.AttemptErrorNone,
		ResponseSnippet: "late-200",
	}, shapedBackoff, time.Now().UTC())
	if err != nil {
		t.Fatalf("RecordOutcome failed: %v", err)
	}
	appliedRace, err := store.SaveDeliveryOutcome(ctx, 0, 0, taskRace, transitionRace.Attempt)
	if err != nil {
		t.Fatalf("SaveDeliveryOutcome failed: %v", err)
	}
	if appliedRace {
		t.Fatal("expected CAS applied=false after task was already CANCELLED")
	}

	gotRace, err := store.GetTask(ctx, taskRace.ID)
	if err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if gotRace.Status != domain.TaskStatusCancelled {
		t.Fatalf("expected task status preserved as CANCELLED, got %s", gotRace.Status)
	}
	attemptsRace, err := store.ListDeliveryAttempts(ctx, taskRace.ID)
	if err != nil || len(attemptsRace) != 1 || attemptsRace[0].ResponseSnippet != "late-200" {
		t.Fatalf("expected audit attempt preserved on CAS miss, got %+v err=%v", attemptsRace, err)
	}
}

func TestStore_CancelTaskDeletesOutboxAndSerializesWithDelayedRelay(t *testing.T) {
	store := openIsolatedStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ep := mustCreateTestEndpoint(t, store, "cancel-outbox")

	baseNow := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	futureAt := baseNow.Add(5 * time.Minute)
	newFutureTask := func(key string) domain.Task {
		t.Helper()
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: key,
			RawPayload:     []byte(`{"k":1}`),
			DeliverAt:      &futureAt,
			MaxAttempts:    1,
			DefaultWindow:  time.Hour,
			Now:            baseNow,
		})
		if err != nil {
			t.Fatalf("NewTask(%s) failed: %v", key, err)
		}
		res, err := store.CreateTaskIdempotent(ctx, task)
		if err != nil {
			t.Fatalf("CreateTaskIdempotent(%s) failed: %v", key, err)
		}
		return res.Task
	}

	// 场景 1：Relay 尚未锁行时，CancelTask 在同一 PG 事务内直接物理删除对应 outbox 行，Relay 永远不会再搬运。
	taskDirect := newFutureTask("cancel-direct-1")
	cancelledDirect, err := store.CancelTask(ctx, taskDirect.ID, baseNow.Add(time.Second))
	if err != nil || cancelledDirect.Status != domain.TaskStatusCancelled {
		t.Fatalf("CancelTask(direct) expected CANCELLED, got task=%+v err=%v", cancelledDirect, err)
	}
	claimedAfterDirect, err := store.ClaimAndDispatchDelayedOutbox(ctx, baseNow, 10, func(_ context.Context, _ []domain.OutboxItem) error {
		t.Fatal("delayed relay must not see outbox row deleted by CancelTask")
		return nil
	})
	if err != nil || claimedAfterDirect != 0 {
		t.Fatalf("expected 0 delayed outbox items after direct cancel, got %d err=%v", claimedAfterDirect, err)
	}

	// 场景 2：Relay 已持 FOR UPDATE 行锁进入回调（模拟正在写 Redis）时，CancelTask 同事务删 outbox 必须等待行锁释放，
	// 确保外层 API 随后的 CancelDelayed 严格晚于 Relay 写 Redis 完成；同时不得阻塞无关任务的取消。
	taskRaced := newFutureTask("cancel-raced-1")
	taskUnrelated := newFutureTask("cancel-unrelated-1")

	relayEntered := make(chan struct{})
	releaseRelay := make(chan struct{})
	relayDone := make(chan error, 1)
	go func() {
		_, claimErr := store.ClaimAndDispatchDelayedOutbox(ctx, baseNow, 1, func(_ context.Context, items []domain.OutboxItem) error {
			if len(items) != 1 || items[0].TaskID != taskRaced.ID {
				return fmt.Errorf("expected raced task %s, got %+v", taskRaced.ID, items)
			}
			close(relayEntered)
			<-releaseRelay
			return nil
		})
		relayDone <- claimErr
	}()

	select {
	case <-relayEntered:
	case <-time.After(3 * time.Second):
		close(releaseRelay)
		t.Fatal("timed out waiting for delayed relay to lock outbox row")
	}

	// 无关任务的取消不受另一行 outbox 行锁影响，立即完成。
	if unrelatedCancelled, err := store.CancelTask(ctx, taskUnrelated.ID, baseNow.Add(2*time.Second)); err != nil || unrelatedCancelled.Status != domain.TaskStatusCancelled {
		close(releaseRelay)
		t.Fatalf("expected unrelated task cancel unblocked, got task=%+v err=%v", unrelatedCancelled, err)
	}

	cancelDone := make(chan error, 1)
	go func() {
		got, cancelErr := store.CancelTask(ctx, taskRaced.ID, baseNow.Add(3*time.Second))
		if cancelErr == nil && got.Status != domain.TaskStatusCancelled {
			cancelErr = fmt.Errorf("expected CANCELLED, got %s", got.Status)
		}
		cancelDone <- cancelErr
	}()

	// Relay 尚未释放行锁前，taskRaced 的 CancelTask 必须保持阻塞等待。
	select {
	case err := <-cancelDone:
		close(releaseRelay)
		t.Fatalf("CancelTask returned before delayed relay committed its outbox row lock (err=%v)", err)
	case <-time.After(150 * time.Millisecond):
	}

	// 放行 Relay 提交后，CancelTask 立即解除阻塞并干净提交 CANCELLED。
	close(releaseRelay)
	if err := <-relayDone; err != nil {
		t.Fatalf("delayed relay failed: %v", err)
	}
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("CancelTask after relay release failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for CancelTask to unblock after relay commit")
	}
}
