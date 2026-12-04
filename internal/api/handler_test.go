package api_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/api"
	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
)

func TestHandler_EndpointsLifecycleAndSecretRedaction(t *testing.T) {
	ctx := t.Context()
	store := &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}
	h, err := api.NewHandler(zap.NewNop(), store, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, []api.ReadinessCheck{
		{Name: "postgres", Probe: &fakeProbe{}, Critical: true},
	}, api.HandlerConfig{})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	createBody := []byte(`{"name":"payments","target_url":"http://localhost:8081/webhook","signing_secret":"shhh"}`)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/endpoints", bytes.NewReader(createBody))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d: %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("shhh")) {
		t.Fatalf("expected signing_secret redacted in response, got %s", rec.Body.String())
	}

	var created endpointResp
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !created.HasSigningSecret || created.Name != "payments" {
		t.Fatalf("unexpected endpoint response: %+v", created)
	}

	patchReq := httptest.NewRequestWithContext(ctx, http.MethodPatch, "/v1/endpoints/"+created.ID.String(), bytes.NewReader([]byte(`{"enabled":false}`)))
	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, patchReq)
	if patchRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on patch, got %d: %s", patchRec.Code, patchRec.Body.String())
	}

	getReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/endpoints/"+created.ID.String(), nil)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on get, got %d", getRec.Code)
	}

	// 模拟读后并发更新：乐观锁冲突应返回 409 ENDPOINT_CONFLICT，不覆盖已有状态。
	store.onBeforeUpdate = func(id uuid.UUID) {
		cur := store.items[id]
		cur.RateLimitQPS = 99
		cur.UpdatedAt = cur.UpdatedAt.Add(time.Second)
		store.items[id] = cur
	}
	conflictPatchReq := httptest.NewRequestWithContext(ctx, http.MethodPatch, "/v1/endpoints/"+created.ID.String(), bytes.NewReader([]byte(`{"enabled":true}`)))
	conflictPatchRec := httptest.NewRecorder()
	h.ServeHTTP(conflictPatchRec, conflictPatchReq)
	if conflictPatchRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on concurrent endpoint update, got %d: %s", conflictPatchRec.Code, conflictPatchRec.Body.String())
	}
	if store.items[created.ID].Enabled || store.items[created.ID].RateLimitQPS != 99 {
		t.Fatalf("expected concurrent change preserved, got %+v", store.items[created.ID])
	}
}

func TestHandler_ReadinessAndTaskCreateIdempotency(t *testing.T) {
	ctx := t.Context()
	epStore := &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}
	taskStore := newFakeTaskStore()
	locker := newFakeLocker()

	fixedNow := time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, fixedNow)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	epStore.items[ep.ID] = ep

	// 服务端时钟从 mutable 变量读取：幂等重试用例会推进 now，验证 request_sha256 指纹不含服务端 Now。
	now := fixedNow
	h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, locker, &fakeDelayedCanceller{}, []api.ReadinessCheck{
		{Name: "postgres", Probe: &fakeProbe{err: errors.New("db down")}, Critical: true},
	}, api.HandlerConfig{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	readyReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil)
	readyRec := httptest.NewRecorder()
	h.ServeHTTP(readyRec, readyReq)
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on failing probe, got %d", readyRec.Code)
	}

	// 首次创建返回 202 Accepted，且保留原始载荷字节。
	rawPayload := `{"z": 1,   "a": "paid"}`
	taskBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":` + rawPayload + `}`)
	taskReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(taskBody))
	taskReq.Header.Set("Idempotency-Key", "k-1")
	taskRec := httptest.NewRecorder()
	h.ServeHTTP(taskRec, taskReq)
	if taskRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on create, got %d: %s", taskRec.Code, taskRec.Body.String())
	}

	var first taskResp
	if err := json.Unmarshal(taskRec.Body.Bytes(), &first); err != nil {
		t.Fatalf("decode task response: %v", err)
	}
	if first.PayloadSHA256 != domain.ComputePayloadSHA256([]byte(rawPayload)) {
		t.Fatalf("expected raw payload sha256 match, got %s", first.PayloadSHA256)
	}
	if len(taskStore.outbox) != 1 {
		t.Fatalf("expected 1 outbox row, got %d", len(taskStore.outbox))
	}

	// 验证已知 task_id 查询链路已绑定 logger.WithTaskID。
	getTaskReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/tasks/"+first.ID.String(), nil)
	getTaskRec := httptest.NewRecorder()
	h.ServeHTTP(getTaskRec, getTaskReq)
	if getTaskRec.Code != http.StatusOK || !taskStore.lastCtxHasTask || taskStore.lastCtxTaskID != first.ID {
		t.Fatalf("expected 200 and task_id bound to ctx, code=%d has=%v got=%s", getTaskRec.Code, taskStore.lastCtxHasTask, taskStore.lastCtxTaskID)
	}

	// 同键同载荷重放返回 200 OK 且不重复写 outbox。
	replayReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(taskBody))
	replayReq.Header.Set("Idempotency-Key", "k-1")
	replayRec := httptest.NewRecorder()
	h.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on idempotent replay, got %d: %s", replayRec.Code, replayRec.Body.String())
	}
	var replayed taskResp
	if err := json.Unmarshal(replayRec.Body.Bytes(), &replayed); err != nil {
		t.Fatalf("decode replay response: %v", err)
	}
	if replayed.ID != first.ID || len(taskStore.outbox) != 1 {
		t.Fatalf("unexpected replay task=%s outbox=%d", replayed.ID, len(taskStore.outbox))
	}

	// 同键异载荷冲突返回 409 Conflict。
	conflictBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"different":true}}`)
	conflictReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(conflictBody))
	conflictReq.Header.Set("Idempotency-Key", "k-1")
	conflictRec := httptest.NewRecorder()
	h.ServeHTTP(conflictRec, conflictReq)
	if conflictRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on payload mismatch, got %d: %s", conflictRec.Code, conflictRec.Body.String())
	}

	// 同键同载荷但自定义 headers 不同时返回 409 Conflict。
	diffHdrBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":` + rawPayload + `,"headers":{"X-Env":"staging"}}`)
	diffHdrReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(diffHdrBody))
	diffHdrReq.Header.Set("Idempotency-Key", "k-1")
	diffHdrRec := httptest.NewRecorder()
	h.ServeHTTP(diffHdrRec, diffHdrReq)
	if diffHdrRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on header mismatch, got %d: %s", diffHdrRec.Code, diffHdrRec.Body.String())
	}

	// 非法自定义 header 名在入口直接返回 400 Bad Request。
	badHdrBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"headers":{"Bad Header":"v"}}`)
	badHdrReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(badHdrBody))
	badHdrReq.Header.Set("Idempotency-Key", "k-bad-hdr")
	badHdrRec := httptest.NewRecorder()
	h.ServeHTTP(badHdrRec, badHdrReq)
	if badHdrRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid header name, got %d: %s", badHdrRec.Code, badHdrRec.Body.String())
	}

	// 未来 30 天内的 deliver_at 返回 202 Accepted。
	future := fixedNow.Add(time.Hour).Format(time.RFC3339)
	futureBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"deliver_at":"` + future + `"}`)
	futureReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(futureBody))
	futureReq.Header.Set("Idempotency-Key", "k-future")
	futureRec := httptest.NewRecorder()
	h.ServeHTTP(futureRec, futureReq)
	if futureRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for future deliver_at within 30 days, got %d: %s", futureRec.Code, futureRec.Body.String())
	}
	var futureCreated taskResp
	if err := json.Unmarshal(futureRec.Body.Bytes(), &futureCreated); err != nil {
		t.Fatalf("decode future task response: %v", err)
	}

	// 同 deliver_at 原样重试（即使推进服务端时钟 5 分钟）：request_sha256 入站意图指纹不含服务端 Now，幂等返回 200 OK。
	now = fixedNow.Add(5 * time.Minute)
	retrySameReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(futureBody))
	retrySameReq.Header.Set("Idempotency-Key", "k-future")
	retrySameRec := httptest.NewRecorder()
	h.ServeHTTP(retrySameRec, retrySameReq)
	if retrySameRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on same deliver_at retry after clock advance, got %d: %s", retrySameRec.Code, retrySameRec.Body.String())
	}
	var retrySameTask taskResp
	if err := json.Unmarshal(retrySameRec.Body.Bytes(), &retrySameTask); err != nil {
		t.Fatalf("decode idempotent retry response: %v", err)
	}
	if retrySameTask.ID != futureCreated.ID {
		t.Fatalf("expected same task id %s on idempotent retry, got %s", futureCreated.ID, retrySameTask.ID)
	}

	// 相同 Idempotency-Key 修改 deliver_at、max_attempts 或 deadline_at 均返回 409 IDEMPOTENCY_CONFLICT。
	deadlineAt := fixedNow.Add(90 * time.Minute).Format(time.RFC3339)
	conflictBodies := map[string][]byte{
		"deliver_at":   []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"deliver_at":"` + fixedNow.Add(2*time.Hour).Format(time.RFC3339) + `"}`),
		"max_attempts": []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"deliver_at":"` + future + `","max_attempts":3}`),
		"deadline_at":  []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"deliver_at":"` + future + `","deadline_at":"` + deadlineAt + `"}`),
	}
	for name, body := range conflictBodies {
		t.Run("same_key_modified_"+name+"_conflicts", func(t *testing.T) {
			conflictReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(body))
			conflictReq.Header.Set("Idempotency-Key", "k-future")
			conflictRec := httptest.NewRecorder()
			h.ServeHTTP(conflictRec, conflictReq)
			if conflictRec.Code != http.StatusConflict {
				t.Fatalf("expected 409 Conflict on modified %s, got %d: %s", name, conflictRec.Code, conflictRec.Body.String())
			}
			var env errorEnvelope
			if err := json.Unmarshal(conflictRec.Body.Bytes(), &env); err != nil {
				t.Fatalf("decode conflict envelope: %v", err)
			}
			if env.Error.Code != "IDEMPOTENCY_CONFLICT" {
				t.Fatalf("expected IDEMPOTENCY_CONFLICT, got %+v", env)
			}
		})
	}

	// 超过当前时间 +30 天的 deliver_at 返回 400 VALIDATION_ERROR（以推进后的服务端时钟为基准）。
	tooFar := now.Add(30*24*time.Hour + time.Minute).Format(time.RFC3339)
	tooFarBody := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"ok":1},"deliver_at":"` + tooFar + `"}`)
	tooFarReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(tooFarBody))
	tooFarReq.Header.Set("Idempotency-Key", "k-too-far")
	tooFarRec := httptest.NewRecorder()
	h.ServeHTTP(tooFarRec, tooFarReq)
	if tooFarRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for deliver_at beyond 30 days, got %d: %s", tooFarRec.Code, tooFarRec.Body.String())
	}
	var tooFarErr errorEnvelope
	if err := json.Unmarshal(tooFarRec.Body.Bytes(), &tooFarErr); err != nil {
		t.Fatalf("decode too-far error envelope: %v", err)
	}
	if tooFarErr.Error.Code != "VALIDATION_ERROR" {
		t.Fatalf("expected VALIDATION_ERROR, got %+v", tooFarErr)
	}
}

func TestHandler_CancelTaskLockMutexAndStateGuard(t *testing.T) {
	ctx := t.Context()
	epStore := &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}
	taskStore := newFakeTaskStore()
	locker := newFakeLocker()
	delayed := &fakeDelayedCanceller{checkLockHeld: locker.isHeld}

	now := time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC)
	currentNow := now
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	epStore.items[ep.ID] = ep

	futureDeliver := now.Add(2 * time.Hour)
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "cancel-1",
		RawPayload:     []byte(`{"k":1}`),
		DeliverAt:      &futureDeliver,
		MaxAttempts:    1,
		DefaultWindow:  24 * time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := taskStore.CreateTaskIdempotent(ctx, task); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}

	h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, locker, delayed, nil, api.HandlerConfig{
		Clock: func() time.Time { return currentNow },
	})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	// 模拟 Worker 正在持锁执行：Cancel 必须返回 409 Conflict 且不改任务状态，也不清理延迟池。
	locker.held[task.ID] = "worker-token"
	inFlightReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+task.ID.String()+"/cancel", nil)
	inFlightRec := httptest.NewRecorder()
	h.ServeHTTP(inFlightRec, inFlightReq)
	if inFlightRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 when execution lock is held, got %d: %s", inFlightRec.Code, inFlightRec.Body.String())
	}
	if taskStore.byID[task.ID].Status != domain.TaskStatusPending || len(delayed.cancelled) != 0 {
		t.Fatalf("expected task untouched and delayed not cancelled, status=%s cancelled=%+v", taskStore.byID[task.ID].Status, delayed.cancelled)
	}

	// 释放锁后可成功取消：持锁期间调 CancelDelayed，固定写入 10m 取消标记（不随 DeadlineAt 拉长）。
	delete(locker.held, task.ID)
	cancelReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+task.ID.String()+"/cancel", nil)
	cancelRec := httptest.NewRecorder()
	h.ServeHTTP(cancelRec, cancelReq)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on cancel, got %d: %s", cancelRec.Code, cancelRec.Body.String())
	}
	if taskStore.byID[task.ID].Status != domain.TaskStatusCancelled {
		t.Fatalf("expected task status CANCELLED, got %s", taskStore.byID[task.ID].Status)
	}
	if !taskStore.lastCtxHasTask || taskStore.lastCtxTaskID != task.ID {
		t.Fatalf("expected task_id bound to cancel ctx, has=%v got=%s", taskStore.lastCtxHasTask, taskStore.lastCtxTaskID)
	}
	const wantCancelMarkerTTL = 10 * time.Minute
	if len(delayed.cancelled) != 1 || delayed.cancelled[0].taskID != task.ID || delayed.cancelled[0].cancelMarkerTTL != wantCancelMarkerTTL || !delayed.lockHeldOnCall {
		t.Fatalf("expected CancelDelayed(%s, %v) while holding lock, got cancelled=%+v lockHeld=%v", task.ID, wantCancelMarkerTTL, delayed.cancelled, delayed.lockHeldOnCall)
	}
	if locker.releaseCount != 1 || len(locker.held) != 0 {
		t.Fatalf("expected lock released once, releaseCount=%d held=%d", locker.releaseCount, len(locker.held))
	}

	// 已过 DeadlineAt 或极远 DeadlineAt 的任务取消时，均统一使用固定 10m 取消标记，不因远期截止时间在 Redis 长期驻留或溢出。
	extremeDeadline := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	deadlineCases := []struct {
		name       string
		key        string
		nowAt      time.Time
		deadlineAt *time.Time
		window     time.Duration
	}{
		{
			name:   "past_deadline",
			key:    "cancel-near-deadline",
			nowAt:  now.Add(20 * time.Minute),
			window: 10 * time.Minute,
		},
		{
			name:       "extreme_deadline",
			key:        "cancel-extreme-deadline",
			nowAt:      now,
			deadlineAt: &extremeDeadline,
			window:     time.Hour,
		},
	}
	for _, tc := range deadlineCases {
		t.Run(tc.name, func(t *testing.T) {
			targetTask, err := domain.NewTask(domain.NewTaskParams{
				Endpoint:       ep,
				IdempotencyKey: tc.key,
				RawPayload:     []byte(`{"k":"` + tc.name + `"}`),
				MaxAttempts:    1,
				DeadlineAt:     tc.deadlineAt,
				DefaultWindow:  tc.window,
				Now:            now,
			})
			if err != nil {
				t.Fatalf("NewTask(%s) failed: %v", tc.name, err)
			}
			if _, err := taskStore.CreateTaskIdempotent(ctx, targetTask); err != nil {
				t.Fatalf("CreateTaskIdempotent(%s) failed: %v", tc.name, err)
			}
			currentNow = tc.nowAt
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+targetTask.ID.String()+"/cancel", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 OK cancelling %s task, got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
			if got := delayed.cancelled[len(delayed.cancelled)-1]; got.taskID != targetTask.ID || got.cancelMarkerTTL != wantCancelMarkerTTL {
				t.Fatalf("expected fixed 10m cancel marker TTL for %s task, got %+v", tc.name, got)
			}
		})
	}

	// 延迟池清理失败仅记告警日志，不得回滚或报错覆盖取消成功结果。
	currentNow = now
	task2, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "cancel-2",
		RawPayload:     []byte(`{"k":2}`),
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask 2 failed: %v", err)
	}
	if _, err := taskStore.CreateTaskIdempotent(ctx, task2); err != nil {
		t.Fatalf("CreateTaskIdempotent 2 failed: %v", err)
	}
	delayed.cancelErr = errors.New("redis down")
	cancel2Req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+task2.ID.String()+"/cancel", nil)
	cancel2Rec := httptest.NewRecorder()
	h.ServeHTTP(cancel2Rec, cancel2Req)
	if cancel2Rec.Code != http.StatusOK || taskStore.byID[task2.ID].Status != domain.TaskStatusCancelled {
		t.Fatalf("expected cancel still 200 CANCELLED when delayed cleanup fails, code=%d status=%s", cancel2Rec.Code, taskStore.byID[task2.ID].Status)
	}

	// 重复取消已终态任务返回 409 Conflict。
	againReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+task.ID.String()+"/cancel", nil)
	againRec := httptest.NewRecorder()
	h.ServeHTTP(againRec, againReq)
	if againRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 cancelling terminal task, got %d: %s", againRec.Code, againRec.Body.String())
	}
}

func TestHandler_SanitizesWrappedErrors(t *testing.T) {
	ctx := t.Context()
	taskID := uuid.New()

	t.Run("wrapped_sentinel_sanitized", func(t *testing.T) {
		taskStore := newFakeTaskStore()
		taskStore.cancelErr = fmt.Errorf("cancel task 123: concurrent state transition (status=PENDING): %w", domain.ErrTaskNotCancellable)
		h, err := api.NewHandler(zap.NewNop(), &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}, taskStore, newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusConflict {
			t.Fatalf("expected 409 Conflict, got %d", rec.Code)
		}
		var body errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode error body: %v", err)
		}
		if body.Error.Code != "TASK_NOT_CANCELLABLE" || body.Error.Message != domain.ErrTaskNotCancellable.Error() {
			t.Fatalf("unexpected error envelope: %+v", body)
		}
		if strings.Contains(rec.Body.String(), "concurrent state transition") {
			t.Fatalf("response leaked internal context: %s", rec.Body.String())
		}
	})

	t.Run("wrapped_validation_stripped", func(t *testing.T) {
		valErr := domain.NewValidationError("payload", "must be valid JSON")
		taskStore := newFakeTaskStore()
		taskStore.cancelErr = fmt.Errorf("internal decode wrapper: %w", valErr)
		h, err := api.NewHandler(zap.NewNop(), &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}, taskStore, newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d", rec.Code)
		}
		var body errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode error body: %v", err)
		}
		if body.Error.Code != "VALIDATION_ERROR" || body.Error.Message != valErr.Error() {
			t.Fatalf("unexpected validation envelope: %+v", body)
		}
	})

	t.Run("non_domain_internal_500", func(t *testing.T) {
		taskStore := newFakeTaskStore()
		taskStore.cancelErr = fmt.Errorf("execution lock ttl must be > 0")
		h, err := api.NewHandler(zap.NewNop(), &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}, taskStore, newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 Internal Server Error, got %d", rec.Code)
		}
		var body errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode error body: %v", err)
		}
		if body.Error.Code != "INTERNAL_ERROR" || body.Error.Message != "internal server error" {
			t.Fatalf("unexpected internal error envelope: %+v", body)
		}
	})
}

func TestHandler_DecodeJSONBodyRejectsTrailingAndDuplicateKeys(t *testing.T) {
	ctx := t.Context()
	h, err := api.NewHandler(zap.NewNop(), &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	cases := []struct {
		name string
		body string
	}{
		{
			name: "trailing_object",
			body: `{"name":"ep","target_url":"http://localhost:8081/webhook"}{}`,
		},
		{
			name: "duplicate_key",
			body: `{"name":"a","name":"b","target_url":"http://localhost:8081/webhook"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/endpoints", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
			}
			var env errorEnvelope
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if env.Error.Code != "INVALID_JSON" {
				t.Fatalf("expected INVALID_JSON, got %+v", env)
			}
		})
	}
}

func TestHandler_DefaultTaskParamsFallback(t *testing.T) {
	ctx := t.Context()
	fixedNow := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	epStore := &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}
	taskStore := newFakeTaskStore()

	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, fixedNow)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	epStore.items[ep.ID] = ep

	// 零值 HandlerConfig 触发缺省回退：max_attempts = 6、默认窗口 = 2h。
	h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{
		Clock: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	body := []byte(`{"endpoint_id":"` + ep.ID.String() + `","payload":{"k":1}}`)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", "default-params-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
	}

	var created taskResp
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode task response: %v", err)
	}
	if created.MaxAttempts != config.DefaultMaxAttempts {
		t.Fatalf("expected default max_attempts=%d, got %d", config.DefaultMaxAttempts, created.MaxAttempts)
	}
	wantDeadline := fixedNow.Add(config.DefaultTaskWindow)
	if !created.DeadlineAt.Equal(wantDeadline) {
		t.Fatalf("expected default deadline %v (now + 2h), got %v", wantDeadline, created.DeadlineAt)
	}
}

func TestHandler_ReadinessTieredDegradationAndShutdownDrain(t *testing.T) {
	newHandlerWithChecks := func(t *testing.T, checks []api.ReadinessCheck) *api.Handler {
		t.Helper()
		h, err := api.NewHandler(
			zap.NewNop(),
			&fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)},
			newFakeTaskStore(),
			newFakeLocker(),
			&fakeDelayedCanceller{},
			checks,
			api.HandlerConfig{},
		)
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}
		return h
	}

	t.Run("all_healthy_returns_200_ready", func(t *testing.T) {
		h := newHandlerWithChecks(t, []api.ReadinessCheck{
			{Name: "postgres", Probe: &fakeProbe{}, Critical: true},
			{Name: "kafka", Probe: &fakeProbe{}, Critical: false},
			{Name: "redis", Probe: &fakeProbe{}, Critical: false},
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		var body readinessResp
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode readiness response: %v", err)
		}
		if body.Status != "ready" || body.Dependencies["postgres"] != "ok" || body.Dependencies["kafka"] != "ok" || body.Dependencies["redis"] != "ok" {
			t.Fatalf("unexpected readiness body: %+v", body)
		}
	})

	t.Run("optional_failure_returns_200_degraded", func(t *testing.T) {
		h := newHandlerWithChecks(t, []api.ReadinessCheck{
			{Name: "postgres", Probe: &fakeProbe{}, Critical: true},
			{Name: "kafka", Probe: &fakeProbe{}, Critical: false},
			{Name: "redis", Probe: &fakeProbe{err: errors.New("redis down")}, Critical: false},
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK on optional dependency failure, got %d: %s", rec.Code, rec.Body.String())
		}
		var body readinessResp
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode readiness response: %v", err)
		}
		if body.Status != "degraded" || body.Dependencies["postgres"] != "ok" || body.Dependencies["kafka"] != "ok" || body.Dependencies["redis"] != "down" {
			t.Fatalf("unexpected degraded readiness body: %+v", body)
		}
	})

	t.Run("optional_hang_does_not_starve_critical_probe", func(t *testing.T) {
		// 可降级探针排在前面且一直阻塞到超时，仍不得饿死硬依赖 PG 探针（两者并发共享超时）。
		hangingOptional := &fakeProbe{
			onPing: func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}
		h := newHandlerWithChecks(t, []api.ReadinessCheck{
			{Name: "redis", Probe: hangingOptional, Critical: false},
			{Name: "postgres", Probe: &fakeProbe{}, Critical: true},
		})
		reqCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(reqCtx, http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 degraded even when optional probe times out, got %d: %s", rec.Code, rec.Body.String())
		}
		var body readinessResp
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode readiness response: %v", err)
		}
		if body.Status != "degraded" || body.Dependencies["postgres"] != "ok" || body.Dependencies["redis"] != "down" {
			t.Fatalf("unexpected readiness body: %+v", body)
		}
	})

	t.Run("critical_failure_returns_503_not_ready", func(t *testing.T) {
		h := newHandlerWithChecks(t, []api.ReadinessCheck{
			{Name: "postgres", Probe: &fakeProbe{err: errors.New("pg down")}, Critical: true},
			{Name: "redis", Probe: &fakeProbe{}, Critical: false},
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 Service Unavailable on critical probe failure, got %d: %s", rec.Code, rec.Body.String())
		}
		var env errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode error envelope: %v", err)
		}
		if env.Error.Code != "NOT_READY" {
			t.Fatalf("expected NOT_READY code, got %+v", env)
		}
	})

	t.Run("mark_not_ready_returns_503_without_pinging_probes", func(t *testing.T) {
		pgProbe := &fakeProbe{}
		h := newHandlerWithChecks(t, []api.ReadinessCheck{
			{Name: "postgres", Probe: pgProbe, Critical: true},
		})
		h.MarkNotReady()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 after MarkNotReady, got %d: %s", rec.Code, rec.Body.String())
		}
		if pgProbe.pingCalled.Load() {
			t.Fatal("expected MarkNotReady to short-circuit without calling probes")
		}
	})

	t.Run("invalid_checks_rejected_in_constructor", func(t *testing.T) {
		cases := []struct {
			name   string
			checks []api.ReadinessCheck
		}{
			{
				name:   "empty_name",
				checks: []api.ReadinessCheck{{Name: "  ", Probe: &fakeProbe{}, Critical: true}},
			},
			{
				name:   "nil_probe",
				checks: []api.ReadinessCheck{{Name: "postgres", Probe: nil, Critical: true}},
			},
			{
				name: "duplicate_name",
				checks: []api.ReadinessCheck{
					{Name: "postgres", Probe: &fakeProbe{}, Critical: true},
					{Name: "postgres", Probe: &fakeProbe{}, Critical: false},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := api.NewHandler(
					zap.NewNop(),
					&fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)},
					newFakeTaskStore(),
					newFakeLocker(),
					&fakeDelayedCanceller{},
					tc.checks,
					api.HandlerConfig{},
				); err == nil {
					t.Fatalf("expected NewHandler to reject %s", tc.name)
				}
			})
		}
	})
}

func TestHandler_CreateTaskMissingPayloadShortCircuitsBeforeEndpointLookup(t *testing.T) {
	ctx := t.Context()
	h, err := api.NewHandler(
		zap.NewNop(),
		&fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)},
		newFakeTaskStore(),
		newFakeLocker(),
		&fakeDelayedCanceller{},
		nil,
		api.HandlerConfig{},
	)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}

	// 即使 endpoint_id 不存在，省略必填 payload 也必须在查库前直接返回 400 VALIDATION_ERROR。
	req := httptest.NewRequestWithContext(
		ctx,
		http.MethodPost,
		"/v1/tasks",
		strings.NewReader(`{"endpoint_id":"`+uuid.NewString()+`"}`),
	)
	req.Header.Set("Idempotency-Key", "missing-payload-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}
	var env errorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Error.Code != "VALIDATION_ERROR" {
		t.Fatalf("expected VALIDATION_ERROR before endpoint lookup, got %+v", env)
	}
}
