package api_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/awu123-create/ferry/internal/api"
	"github.com/awu123-create/ferry/internal/domain"
)

func TestHandler_RequestTimeoutAndGatewayTimeoutMapping(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	t.Run("v1_routes_attach_default_5s_timeout_and_respect_tighter_parent", func(t *testing.T) {
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		h, err := api.NewHandler(zap.NewNop(), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		start := time.Now()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		after := time.Now()
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if !epStore.lastGetHasDeadline {
			t.Fatal("expected /v1/* route to attach a request deadline")
		}
		if epStore.lastGetDeadline.Sub(start) < 5*time.Second || epStore.lastGetDeadline.Sub(after) > 5*time.Second {
			t.Fatalf("expected default /v1/* timeout = 5s, got [%v, %v]", epStore.lastGetDeadline.Sub(after), epStore.lastGetDeadline.Sub(start))
		}

		tightCtx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		wantDeadline, _ := tightCtx.Deadline()
		tightReq := httptest.NewRequestWithContext(tightCtx, http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil)
		tightRec := httptest.NewRecorder()
		h.ServeHTTP(tightRec, tightReq)
		if tightRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK with tighter ctx, got %d", tightRec.Code)
		}
		if !epStore.lastGetDeadline.Equal(wantDeadline) {
			t.Fatalf("expected tighter parent deadline %v preserved, got %v", wantDeadline, epStore.lastGetDeadline)
		}
	})

	t.Run("probes_bypass_v1_5s_timeout", func(t *testing.T) {
		probe := &fakeProbe{}
		h, err := api.NewHandler(zap.NewNop(), &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{}}, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, []api.ReadinessCheck{
			{Name: "postgres", Probe: probe, Critical: true},
		}, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		healthRec := httptest.NewRecorder()
		h.ServeHTTP(healthRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", nil))
		if healthRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK from /healthz, got %d", healthRec.Code)
		}

		start := time.Now()
		readyRec := httptest.NewRecorder()
		h.ServeHTTP(readyRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", nil))
		after := time.Now()
		if readyRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK from /readyz, got %d", readyRec.Code)
		}
		if !probe.pingHasDeadline || probe.pingDeadline.Sub(start) < 2*time.Second || probe.pingDeadline.Sub(after) > 2*time.Second {
			t.Fatalf("expected /readyz to keep 2s readiness timeout, has=%v bounds=[%v, %v]",
				probe.pingHasDeadline, probe.pingDeadline.Sub(after), probe.pingDeadline.Sub(start))
		}
	})

	t.Run("deadline_exceeded_returns_504_logs_root_cause_and_sanitizes_response", func(t *testing.T) {
		core, logs := observer.New(zapcore.ErrorLevel)
		epStore := &fakeEndpointStore{
			items:  map[uuid.UUID]domain.Endpoint{ep.ID: ep},
			getErr: fmt.Errorf("pg query timeout on internal-db:5432: %w", context.DeadlineExceeded),
		}
		h, err := api.NewHandler(zap.New(core), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 Gateway Timeout, got %d: %s", rec.Code, rec.Body.String())
		}
		var env errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode 504 error envelope: %v", err)
		}
		if env.Error.Code != "GATEWAY_TIMEOUT" || env.Error.Message != "request timed out" {
			t.Fatalf("unexpected 504 envelope: %+v", env)
		}
		if strings.Contains(rec.Body.String(), "internal-db") {
			t.Fatalf("504 response leaked internal error details: %s", rec.Body.String())
		}
		timedOutLogs := logs.FilterMessage("api request timed out")
		if timedOutLogs.Len() != 1 {
			t.Fatalf("expected 1 timeout error log, got %d", timedOutLogs.Len())
		}
		if gotErr, _ := timedOutLogs.All()[0].ContextMap()["error"].(string); !strings.Contains(gotErr, "internal-db:5432") {
			t.Fatalf("expected root cause logged server-side, got %q", gotErr)
		}
	})

	t.Run("context_canceled_is_not_mapped_to_504", func(t *testing.T) {
		epStore := &fakeEndpointStore{
			items:  map[uuid.UUID]domain.Endpoint{ep.ID: ep},
			getErr: fmt.Errorf("client closed connection: %w", context.Canceled),
		}
		h, err := api.NewHandler(zap.NewNop(), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 Internal Server Error for context.Canceled, got %d: %s", rec.Code, rec.Body.String())
		}
		var env errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode 500 error envelope: %v", err)
		}
		if env.Error.Code != "INTERNAL_ERROR" {
			t.Fatalf("expected INTERNAL_ERROR, got %+v", env)
		}
	})
}

func TestHandler_CancelTaskSharedLockDeadlineAndDisconnectCleanup(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	t.Run("short_cancel_lock_shares_single_deadline_below_ttl", func(t *testing.T) {
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		taskStore := newFakeTaskStore()
		locker := newFakeLocker()
		delayed := &fakeDelayedCanceller{}

		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "cancel-budget-1",
			RawPayload:     []byte(`{"k":1}`),
			MaxAttempts:    1,
			DefaultWindow:  time.Hour,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("NewTask failed: %v", err)
		}
		if _, err := taskStore.CreateTaskIdempotent(t.Context(), task); err != nil {
			t.Fatalf("CreateTaskIdempotent failed: %v", err)
		}

		// CancelLockTTL=2s -> 共享预算 1.5s，小于 /v1/* 的 5s 默认请求超时且与调度抖动无关。
		const cancelLockTTL = 2 * time.Second
		const wantBudget = 1500 * time.Millisecond
		h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, locker, delayed, nil, api.HandlerConfig{
			CancelLockTTL: cancelLockTTL,
			Clock:         func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		start := time.Now()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/tasks/"+task.ID.String()+"/cancel", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		after := time.Now()
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if !locker.acquireHasDeadline || !taskStore.cancelHasDeadline || !delayed.cancelHasDeadline || !locker.releaseHasDeadline {
			t.Fatalf("expected deadlines on all cancelTask steps: acquire=%v cancel=%v delayed=%v release=%v",
				locker.acquireHasDeadline, taskStore.cancelHasDeadline, delayed.cancelHasDeadline, locker.releaseHasDeadline)
		}
		if !locker.acquireDeadline.Equal(taskStore.cancelDeadline) ||
			!taskStore.cancelDeadline.Equal(delayed.cancelDeadline) ||
			!delayed.cancelDeadline.Equal(locker.releaseDeadline) {
			t.Fatalf("expected all cancelTask steps to share exact deadline: acquire=%v cancel=%v delayed=%v release=%v",
				locker.acquireDeadline, taskStore.cancelDeadline, delayed.cancelDeadline, locker.releaseDeadline)
		}
		if locker.acquireDeadline.Sub(start) < wantBudget || locker.acquireDeadline.Sub(after) >= cancelLockTTL {
			t.Fatalf("expected shared cancel deadline = start + %v (< %v), got [%v, %v]",
				wantBudget, cancelLockTTL, locker.acquireDeadline.Sub(after), locker.acquireDeadline.Sub(start))
		}
	})

	t.Run("client_disconnect_after_pg_cancel_still_cleans_up_within_lock_deadline", func(t *testing.T) {
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		taskStore := newFakeTaskStore()
		locker := newFakeLocker()
		delayed := &fakeDelayedCanceller{}

		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "cancel-disconnect-1",
			RawPayload:     []byte(`{"k":2}`),
			MaxAttempts:    1,
			DefaultWindow:  time.Hour,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("NewTask failed: %v", err)
		}
		if _, err := taskStore.CreateTaskIdempotent(t.Context(), task); err != nil {
			t.Fatalf("CreateTaskIdempotent failed: %v", err)
		}

		reqCtx, cancelClient := context.WithCancel(t.Context())
		taskStore.onCancel = func(_ context.Context) error {
			// 模拟 PG 取消提交完成瞬间客户端断开连接：后续延迟池清理与放锁必须继续执行且沿用同一锁内截止时间。
			cancelClient()
			return nil
		}

		h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, locker, delayed, nil, api.HandlerConfig{
			CancelLockTTL: 10 * time.Second,
			Clock:         func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/tasks/"+task.ID.String()+"/cancel", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK after commit + disconnect, got %d: %s", rec.Code, rec.Body.String())
		}
		if delayed.cancelCtxErr != nil || locker.releaseCtxErr != nil {
			t.Fatalf("expected cleanup and release contexts unaffected by client disconnect, delayedErr=%v releaseErr=%v",
				delayed.cancelCtxErr, locker.releaseCtxErr)
		}
		if !delayed.cancelDeadline.Equal(locker.acquireDeadline) || !locker.releaseDeadline.Equal(locker.acquireDeadline) {
			t.Fatalf("expected post-disconnect cleanup/release to keep shared lock deadline: acquire=%v delayed=%v release=%v",
				locker.acquireDeadline, delayed.cancelDeadline, locker.releaseDeadline)
		}
	})
}
