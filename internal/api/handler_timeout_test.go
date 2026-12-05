package api_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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

	t.Run("v1_routes_attach_finite_deadline_and_respect_tighter_parent", func(t *testing.T) {
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		h, err := api.NewHandler(zap.NewNop(), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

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
		if !epStore.lastGetDeadline.After(after) {
			t.Fatalf("expected /v1/* route to attach a finite positive deadline, got %v", epStore.lastGetDeadline)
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

	t.Run("probes_bypass_v1_timeout_with_independent_shorter_deadline", func(t *testing.T) {
		probe := &fakeProbe{}
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{}}
		h, err := api.NewHandler(zap.NewNop(), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, []api.ReadinessCheck{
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

		// 先记录 /v1/* 默认截止时间作为基准：探针路由独立于它绑定自己的有限超时。
		v1Rec := httptest.NewRecorder()
		h.ServeHTTP(v1Rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil))
		if !epStore.lastGetHasDeadline {
			t.Fatal("expected /v1/* route to attach a request deadline")
		}
		v1Deadline := epStore.lastGetDeadline

		readyRec := httptest.NewRecorder()
		h.ServeHTTP(readyRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", nil))
		after := time.Now()
		if readyRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK from /readyz, got %d", readyRec.Code)
		}
		if !probe.pingHasDeadline || !probe.pingDeadline.After(after) {
			t.Fatalf("expected /readyz probe to bind a finite positive timeout, has=%v deadline=%v",
				probe.pingHasDeadline, probe.pingDeadline)
		}
		// 探针截止时间必须独立于 /v1/* 且严格更短，不允许复用或超过业务路由预算。
		if !probe.pingDeadline.Before(v1Deadline) {
			t.Fatalf("expected /readyz probe deadline %v strictly shorter than /v1/* default %v",
				probe.pingDeadline, v1Deadline)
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

	t.Run("real_client_cancel_logs_debug_without_error", func(t *testing.T) {
		// 客户端已真实取消 reqCtx：同一下游返回 context.Canceled 包装错误时仅记 Debug 日志，不打 Error 告警。
		core, logs := observer.New(zapcore.DebugLevel)
		epStore := &fakeEndpointStore{
			items:  map[uuid.UUID]domain.Endpoint{ep.ID: ep},
			getErr: fmt.Errorf("client closed connection: %w", context.Canceled),
		}
		h, err := api.NewHandler(zap.New(core), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}

		reqCtx, cancelClient := context.WithCancel(t.Context())
		cancelClient()
		req := httptest.NewRequestWithContext(reqCtx, http.MethodGet, "/v1/endpoints/"+ep.ID.String(), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if got := logs.FilterMessage("client canceled api request"); got.Len() != 1 {
			t.Fatalf("expected 1 debug log on client cancel, got %d", got.Len())
		}
		if got := logs.FilterLevelExact(zapcore.ErrorLevel); got.Len() != 0 {
			t.Fatalf("expected no Error logs on client cancel, got %d: %v", got.Len(), got.All())
		}
	})
}

// stallReader 阻塞直到通道关闭，模拟客户端中途停止发送请求体的慢速写端。
type stallReader struct{ ch chan struct{} }

func (s stallReader) Read([]byte) (int, error) {
	<-s.ch
	return 0, io.EOF
}

// waitUntil 在 timeout 内轮询 cond，避免盲等固定睡眠。
func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestHandler_SlowRequestBodyReadDeadline 在真实 http.Server 上验证：
// withRequestTimeout 绑定的底层读截止时间唤醒慢请求体读取并返回脱敏 504；
// 客户端中途断连时仅记 Debug 日志降级，不打 Error 告警。
func TestHandler_SlowRequestBodyReadDeadline(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	t.Run("slow_body_returns_504_within_request_timeout", func(t *testing.T) {
		core, logs := observer.New(zapcore.ErrorLevel)
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		h, err := api.NewHandler(zap.New(core), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{
			RequestTimeout: 200 * time.Millisecond,
			Clock:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}
		srv := httptest.NewServer(h)
		defer srv.Close()

		stall := make(chan struct{})
		body := io.MultiReader(strings.NewReader(`{"name":"x"`), stallReader{stall})
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/endpoints", body)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		started := time.Now()
		resp, err := http.DefaultClient.Do(req)
		close(stall)
		if err != nil {
			t.Fatalf("expected 504 response, got client error: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 Gateway Timeout, got %d", resp.StatusCode)
		}
		if elapsed := time.Since(started); elapsed < 200*time.Millisecond {
			t.Fatalf("expected response after request timeout, got %v", elapsed)
		}
		raw, _ := io.ReadAll(resp.Body)
		var env errorEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("decode 504 envelope: %v (raw=%s)", err, raw)
		}
		if env.Error.Code != "GATEWAY_TIMEOUT" || env.Error.Message != "request timed out" {
			t.Fatalf("unexpected 504 envelope: %+v (raw=%s)", env, raw)
		}
		if strings.Contains(string(raw), "name") {
			t.Fatalf("504 response leaked request details: %s", raw)
		}
		if got := logs.FilterMessage("api request timed out"); got.Len() != 1 {
			t.Fatalf("expected 1 timeout error log, got %d", got.Len())
		}
	})

	t.Run("client_disconnect_during_body_read_logs_debug_only", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)
		epStore := &fakeEndpointStore{items: map[uuid.UUID]domain.Endpoint{ep.ID: ep}}
		h, err := api.NewHandler(zap.New(core), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{
			RequestTimeout: 10 * time.Second,
			Clock:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}
		srv := httptest.NewServer(h)
		defer srv.Close()

		stall := make(chan struct{})
		reqCtx, cancelClient := context.WithCancel(t.Context())
		body := io.MultiReader(strings.NewReader(`{"name":"x"`), stallReader{stall})
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, srv.URL+"/v1/endpoints", body)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		clientDone := make(chan struct{})
		go func() {
			resp, doErr := http.DefaultClient.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			_ = doErr
			close(clientDone)
		}()

		// 客户端中途断连：服务端仅记 Debug 日志降级，不打 Error 告警也不写错误响应。
		time.Sleep(100 * time.Millisecond)
		cancelClient()
		waitUntil(t, 3*time.Second, "debug log for client cancel", func() bool {
			return logs.FilterMessage("client canceled api request").Len() == 1
		})
		close(stall)
		select {
		case <-clientDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting client to observe disconnect")
		}
		if got := logs.FilterLevelExact(zapcore.ErrorLevel); got.Len() != 0 {
			t.Fatalf("expected no Error logs on client disconnect, got %d: %v", got.Len(), got.All())
		}
	})

	t.Run("keep_alive_connection_remains_healthy_after_downstream_504", func(t *testing.T) {
		var slowFirst atomic.Bool
		slowFirst.Store(true)
		epStore := &fakeEndpointStore{
			items: map[uuid.UUID]domain.Endpoint{ep.ID: ep},
			onGet: func(ctx context.Context) error {
				if slowFirst.CompareAndSwap(true, false) {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			},
		}
		h, err := api.NewHandler(zap.NewNop(), epStore, newFakeTaskStore(), newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{
			RequestTimeout: 80 * time.Millisecond,
			Clock:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewHandler failed: %v", err)
		}
		srv := httptest.NewServer(h)
		defer srv.Close()

		// 强制只开单条 HTTP/1.1 Keep-Alive 连接：验证无体 GET 请求超时 504 不会毒化该连接上的后续请求。
		tr := &http.Transport{
			MaxConnsPerHost:     1,
			MaxIdleConnsPerHost: 1,
		}
		defer tr.CloseIdleConnections()
		cli := &http.Client{Transport: tr}

		req1, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/endpoints/"+ep.ID.String(), nil)
		if err != nil {
			t.Fatalf("build first GET: %v", err)
		}
		resp1, err := cli.Do(req1)
		if err != nil {
			t.Fatalf("first GET failed: %v", err)
		}
		_, _ = io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("expected first GET 504, got %d", resp1.StatusCode)
		}

		// 同一条 Keep-Alive 连接紧跟正常 GET 与 POST /v1/tasks，必须正常返回业务 JSON 而非静默 200 空体。
		req2, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/endpoints/"+ep.ID.String(), nil)
		if err != nil {
			t.Fatalf("build second GET: %v", err)
		}
		resp2, err := cli.Do(req2)
		if err != nil {
			t.Fatalf("second GET on reused keep-alive conn failed: %v", err)
		}
		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK || len(body2) == 0 {
			t.Fatalf("expected 200 OK with non-empty JSON on keep-alive reuse, got status=%d body=%q", resp2.StatusCode, body2)
		}

		postReq, err := http.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			srv.URL+"/v1/tasks",
			strings.NewReader(`{"endpoint_id":"`+ep.ID.String()+`","payload":{"ok":true}}`),
		)
		if err != nil {
			t.Fatalf("build POST /v1/tasks: %v", err)
		}
		postReq.Header.Set("Idempotency-Key", "keep-alive-after-504")
		resp3, err := cli.Do(postReq)
		if err != nil {
			t.Fatalf("POST /v1/tasks on reused keep-alive conn failed: %v", err)
		}
		body3, _ := io.ReadAll(resp3.Body)
		_ = resp3.Body.Close()
		if resp3.StatusCode != http.StatusAccepted || len(body3) == 0 {
			t.Fatalf("expected 202 Accepted on keep-alive reuse, got status=%d body=%q", resp3.StatusCode, body3)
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

		// CancelLockTTL=2s：共享截止时间必须为正且严格小于实际申请的锁租期，与调度抖动无关。
		const cancelLockTTL = 2 * time.Second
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
		if !locker.acquireDeadline.After(after) {
			t.Fatalf("expected positive remaining cancel budget, got %v", locker.acquireDeadline)
		}
		if !locker.acquireDeadline.Before(start.Add(locker.acquireTTL)) {
			t.Fatalf("expected shared cancel deadline strictly below lock TTL %v, got %v",
				locker.acquireTTL, locker.acquireDeadline)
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
