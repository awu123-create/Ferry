package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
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
