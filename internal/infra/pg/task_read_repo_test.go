package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestStore_TaskListFiltersOrderAndLimits(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	ctx := context.Background()

	epA := mustCreateTestEndpoint(t, env.store, "list-a")
	epB := mustCreateTestEndpoint(t, env.store, "list-b")

	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	tieA := insertTaskRow(t, raw, epA.ID, "tie-a", "PENDING", base, base, nil)
	tieB := insertTaskRow(t, raw, epA.ID, "tie-b", "SUCCEEDED", base, base, &base)
	older := insertTaskRow(t, raw, epB.ID, "older", "DEAD_LETTER", base.Add(-time.Minute), base, &base)
	newer := insertTaskRow(t, raw, epB.ID, "newer", "DEAD_LETTER", base.Add(time.Minute), base, &base)

	list := func(filter domain.TaskListFilter) []uuid.UUID {
		t.Helper()
		tasks, err := env.store.ListTasks(ctx, filter)
		if err != nil {
			t.Fatalf("ListTasks failed: %v", err)
		}
		ids := make([]uuid.UUID, 0, len(tasks))
		for _, task := range tasks {
			ids = append(ids, task.ID)
		}
		return ids
	}

	// 无过滤：created_at DESC 决胜，同毫秒平手按 id DESC。
	all := list(domain.TaskListFilter{Limit: 10})
	wantAll := []uuid.UUID{newer, maxUUID(tieA, tieB), minUUID(tieA, tieB), older}
	if !equalIDs(all, wantAll) {
		t.Fatalf("unexpected unfiltered order: got %v want %v", all, wantAll)
	}

	// limit 截断：只取最新的 1 条。
	limited := list(domain.TaskListFilter{Limit: 1})
	if !equalIDs(limited, []uuid.UUID{newer}) {
		t.Fatalf("unexpected limited result: %v", limited)
	}

	// status 过滤：仅命中两条 DEAD_LETTER，且保持时间倒序。
	dlqStatus := domain.TaskStatusDeadLetter
	dl := list(domain.TaskListFilter{Limit: 10, Status: &dlqStatus})
	if !equalIDs(dl, []uuid.UUID{newer, older}) {
		t.Fatalf("unexpected status filter result: %v", dl)
	}

	// endpoint_id 过滤。
	epBFilter := epB.ID
	byEndpoint := list(domain.TaskListFilter{Limit: 10, EndpointID: &epBFilter})
	if !equalIDs(byEndpoint, []uuid.UUID{newer, older}) {
		t.Fatalf("unexpected endpoint filter result: %v", byEndpoint)
	}

	// 组合过滤：endpoint + status。
	combined := list(domain.TaskListFilter{Limit: 10, EndpointID: &epBFilter, Status: &dlqStatus})
	if !equalIDs(combined, []uuid.UUID{newer, older}) {
		t.Fatalf("unexpected combined filter result: %v", combined)
	}

	// 命中为空时返回非 nil 空切片。
	succStatus := domain.TaskStatusSucceeded
	empty := list(domain.TaskListFilter{Limit: 10, EndpointID: &epBFilter, Status: &succStatus})
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty result, got %v", empty)
	}

	// limit 越界直接报参数错误。
	for _, limit := range []int{0, -1, domain.MaxTaskListLimit + 1} {
		if _, err := env.store.ListTasks(ctx, domain.TaskListFilter{Limit: limit}); err == nil {
			t.Fatalf("expected error for limit=%d", limit)
		}
	}
}

func maxUUID(a, b uuid.UUID) uuid.UUID {
	if a.String() > b.String() {
		return a
	}
	return b
}

func minUUID(a, b uuid.UUID) uuid.UUID {
	if a.String() < b.String() {
		return a
	}
	return b
}
