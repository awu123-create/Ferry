package pg_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/pg"
	"github.com/awu123-create/ferry/internal/logger"
)

func TestStore_UpdateEndpointOptimisticLock(t *testing.T) {
	store := openIsolatedStore(t)
	ctx := context.Background()
	ep := mustCreateTestEndpoint(t, store, "billing")

	ep1, err := store.GetEndpoint(ctx, ep.ID)
	if err != nil {
		t.Fatalf("GetEndpoint 1 failed: %v", err)
	}
	ep2, err := store.GetEndpoint(ctx, ep.ID)
	if err != nil {
		t.Fatalf("GetEndpoint 2 failed: %v", err)
	}

	expected1 := ep1.UpdatedAt
	disabled := false
	if err := ep1.ApplyUpdate(domain.UpdateEndpointParams{Enabled: &disabled}, time.Now().UTC()); err != nil {
		t.Fatalf("ApplyUpdate 1 failed: %v", err)
	}
	if err := store.UpdateEndpoint(ctx, ep1, expected1); err != nil {
		t.Fatalf("UpdateEndpoint 1 failed: %v", err)
	}

	// 持有旧 updated_at 的并发更新应返回 ErrEndpointConflict，不得覆盖禁用状态。
	expected2 := ep2.UpdatedAt
	qps := 120.0
	if err := ep2.ApplyUpdate(domain.UpdateEndpointParams{RateLimitQPS: &qps}, time.Now().UTC()); err != nil {
		t.Fatalf("ApplyUpdate 2 failed: %v", err)
	}
	if err := store.UpdateEndpoint(ctx, ep2, expected2); !errors.Is(err, domain.ErrEndpointConflict) {
		t.Fatalf("expected ErrEndpointConflict on stale updated_at, got %v", err)
	}

	latest, err := store.GetEndpoint(ctx, ep.ID)
	if err != nil {
		t.Fatalf("GetEndpoint latest failed: %v", err)
	}
	if latest.Enabled || latest.RateLimitQPS == 120.0 {
		t.Fatalf("expected first update preserved and stale update rejected, got %+v", latest)
	}

	// 不存在的 Endpoint 应返回 ErrEndpointNotFound。
	missing := ep1
	missing.ID = uuid.New()
	if err := store.UpdateEndpoint(ctx, missing, time.Now().UTC()); !errors.Is(err, domain.ErrEndpointNotFound) {
		t.Fatalf("expected ErrEndpointNotFound for missing endpoint, got %v", err)
	}
}

// TestStore_GormLoggerParamsFilterRedactsSensitiveValues 在真实 PG 上验证 GormLogger.ParamsFilter：
// 纳秒慢查询阈值下写入含敏感 signing_secret 的 Endpoint 与含 Authorization 自定义头的 Task，
// 捕获到的慢 SQL 日志仅含参数化模板，不泄露任何敏感字段明文。
func TestStore_GormLoggerParamsFilterRedactsSensitiveValues(t *testing.T) {
	env := setupIsolatedPG(t)

	core, logs := observer.New(zapcore.DebugLevel)
	store, err := pg.Open(context.Background(), env.dsn, logger.NewGormLogger(zap.New(core), time.Nanosecond))
	if err != nil {
		t.Fatalf("open instrumented pg.Store failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	ctx := context.Background()

	secret := "whsec_redact_canary_secret_99"
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:          "redact-probe",
		TargetURL:     "http://localhost:8081/webhook",
		SigningSecret: secret,
	}, time.Now().UTC())
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	if err := store.CreateEndpoint(ctx, ep); err != nil {
		t.Fatalf("CreateEndpoint failed: %v", err)
	}

	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "redact-probe-1",
		RawPayload:     []byte(`{"authorization":"top_secret_jwt_99"}`),
		Headers: map[string]string{
			"authorization":  "Bearer top_secret_jwt_99",
			"x-canary-token": "whsec_redact_canary_secret_99",
		},
		MaxAttempts:   1,
		DefaultWindow: time.Hour,
		Now:           time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, task); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}

	slowLogs := logs.FilterMessage("slow sql query")
	if slowLogs.Len() == 0 {
		t.Fatal("expected at least one slow sql log entry")
	}
	for _, entry := range slowLogs.All() {
		dump := fmt.Sprintf("%s %v", entry.Message, entry.ContextMap())
		if strings.Contains(dump, secret) {
			t.Fatalf("slow sql log leaked signing secret: %s", dump)
		}
		if strings.Contains(dump, "top_secret_jwt_99") {
			t.Fatalf("slow sql log leaked sensitive header value: %s", dump)
		}
		if strings.Contains(dump, "whsec_redact_canary_secret_99") {
			t.Fatalf("slow sql log leaked canary secret value: %s", dump)
		}
	}
}
