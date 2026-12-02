package pg_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/pg"
	"github.com/awu123-create/ferry/migrations"
)

// openReplayRawConn 打开直连隔离库的 database/sql 连接，供精确造数与 outbox 断言使用。
func openReplayRawConn(t *testing.T, env isolatedPGEnv) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", env.dsn)
	if err != nil {
		t.Fatalf("open raw seed connection: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

// insertTaskRow 以精确受控的时间列直插一行任务，返回生成的 UUIDv7。
func insertTaskRow(t *testing.T, db *sql.DB, epID uuid.UUID, key, status string, createdAt, updatedAt time.Time, completedAt *time.Time) uuid.UUID {
	t.Helper()

	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("generate uuid: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, `
		INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
		VALUES ($1, $2, $3, '\x7b7d'::bytea, 'seed', '{}'::jsonb, $4, 0, 6, $5, $6, '', 0, $7, $8, $9)
	`, id, epID, key, status, createdAt, createdAt.Add(time.Hour), createdAt, updatedAt, completedAt)
	if err != nil {
		t.Fatalf("insert task row %q: %v", key, err)
	}
	return id
}

func mustDisableEndpoint(t *testing.T, store *pg.Store, ep domain.Endpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// 乐观锁旧值必须在变更前取快照（ApplyUpdate 会同步推进 UpdatedAt）。
	expected := ep.UpdatedAt
	disabled := false
	if err := ep.ApplyUpdate(domain.UpdateEndpointParams{Enabled: &disabled}, time.Now().UTC()); err != nil {
		t.Fatalf("ApplyUpdate(disable) failed: %v", err)
	}
	if err := store.UpdateEndpoint(ctx, ep, expected); err != nil {
		t.Fatalf("UpdateEndpoint(disable) failed: %v", err)
	}
}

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

func equalIDs(got, want []uuid.UUID) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestStore_ReplayTaskAtomicityAndConcurrency(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	ctx := context.Background()
	ep := mustCreateTestEndpoint(t, env.store, "replay-atomic")

	// 真实领域流：创建任务 -> 4xx 失败 -> DEAD_LETTER。
	outcomeAt := time.Now().UTC().Truncate(time.Microsecond)
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "replay-atomic-1",
		RawPayload:     []byte(`{"k":1}`),
		Headers:        map[string]string{"X-Env": "test"},
		MaxAttempts:    2,
		DefaultWindow:  time.Hour,
		Now:            outcomeAt,
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	if _, err := env.store.CreateTaskIdempotent(ctx, task); err != nil {
		t.Fatalf("CreateTaskIdempotent failed: %v", err)
	}
	backoff := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}
	transition, err := task.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:   400,
		DurationMs:   9,
		ErrorKind:    domain.AttemptErrorHTTP4xx,
		ErrorMessage: "HTTP 400",
	}, backoff, outcomeAt)
	if err != nil {
		t.Fatalf("RecordOutcome failed: %v", err)
	}
	if _, err := env.store.SaveDeliveryOutcome(ctx, 0, 0, task, transition.Attempt); err != nil {
		t.Fatalf("SaveDeliveryOutcome failed: %v", err)
	}

	replayAt := outcomeAt.Add(time.Hour)
	if _, err := env.store.ReplayTask(ctx, task.ID, 0, replayAt); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for zero window, got %v", err)
	}

	replayed, err := env.store.ReplayTask(ctx, task.ID, 2*time.Hour, replayAt)
	if err != nil {
		t.Fatalf("ReplayTask failed: %v", err)
	}
	if replayed.Status != domain.TaskStatusPending || replayed.Attempt != 0 || replayed.ReplayCount != 1 {
		t.Fatalf("unexpected replayed task lifecycle: %+v", replayed)
	}
	if !replayed.NextRunAt.Equal(replayAt) || !replayed.DeadlineAt.Equal(replayAt.Add(2*time.Hour)) || replayed.CompletedAt != nil || replayed.LastError != "" {
		t.Fatalf("unexpected replayed schedule: %+v", replayed)
	}
	if replayed.MaxAttempts != 2 || string(replayed.Payload) != `{"k":1}` || replayed.Headers["X-Env"] != "test" {
		t.Fatalf("replay must keep business facts, got %+v", replayed)
	}

	got, err := env.store.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	if got.Status != domain.TaskStatusPending || got.ReplayCount != 1 || got.CompletedAt != nil {
		t.Fatalf("unexpected persisted replayed task: %+v", got)
	}

	// outbox 行与任务更新同事务写入；任务创建时已有一条旧发件箱行，取最新一条断言重放行为。
	outboxCtx, cancelOutbox := context.WithTimeout(ctx, 5*time.Second)
	defer cancelOutbox()
	var deliverAt, outboxCreatedAt time.Time
	if err := raw.QueryRowContext(outboxCtx,
		"SELECT deliver_at, created_at FROM outbox WHERE task_id = $1 ORDER BY id DESC LIMIT 1", task.ID,
	).Scan(&deliverAt, &outboxCreatedAt); err != nil {
		t.Fatalf("select replay outbox row: %v", err)
	}
	if !deliverAt.Equal(replayAt) || !outboxCreatedAt.Equal(replayAt) {
		t.Fatalf("expected outbox deliver_at == created_at == replay ts %v, got %v / %v", replayAt, deliverAt, outboxCreatedAt)
	}

	// 重复重放已回到 PENDING 的任务：非死信判定优先，返回 ErrTaskNotReplayable。
	if _, err := env.store.ReplayTask(ctx, task.ID, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrTaskNotReplayable) {
		t.Fatalf("expected ErrTaskNotReplayable on second replay, got %v", err)
	}

	// 不存在的任务返回 ErrTaskNotFound。
	if _, err := env.store.ReplayTask(ctx, uuid.New(), 2*time.Hour, replayAt); !errors.Is(err, domain.ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got %v", err)
	}

	// 目标端点被禁用的死信返回 ErrEndpointDisabled。
	epDisabled, err := env.store.GetEndpoint(ctx, ep.ID)
	if err != nil {
		t.Fatalf("GetEndpoint failed: %v", err)
	}
	mustDisableEndpoint(t, env.store, epDisabled)
	dlOnDisabled := insertTaskRow(t, raw, ep.ID, "replay-atomic-disabled", "DEAD_LETTER", outcomeAt.Add(-time.Minute), outcomeAt, &outcomeAt)
	if _, err := env.store.ReplayTask(ctx, dlOnDisabled, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrEndpointDisabled) {
		t.Fatalf("expected ErrEndpointDisabled, got %v", err)
	}

	// 并发双 goroutine 重放同一条死信：行锁串行化后恰好 1 成功 + 1 ErrTaskNotReplayable + 1 条 outbox。
	raceEp := mustCreateTestEndpoint(t, env.store, "replay-atomic-race")
	raceDL := insertTaskRow(t, raw, raceEp.ID, "replay-atomic-race-dl", "DEAD_LETTER", outcomeAt, outcomeAt, &outcomeAt)

	start := make(chan struct{})
	results := make([]domain.Task, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = env.store.ReplayTask(ctx, raceDL, 2*time.Hour, replayAt)
		}(i)
	}
	close(start)
	wg.Wait()

	var successCount, notReplayableCount int
	for i := range 2 {
		switch {
		case errs[i] == nil:
			successCount++
		case errors.Is(errs[i], domain.ErrTaskNotReplayable):
			notReplayableCount++
		default:
			t.Fatalf("unexpected replay error: %v", errs[i])
		}
	}
	if successCount != 1 || notReplayableCount != 1 {
		t.Fatalf("expected exactly 1 success + 1 not replayable, got %d/%d (errs: %v, %v)", successCount, notReplayableCount, errs[0], errs[1])
	}

	outboxCtx2, cancelCount := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCount()
	var outboxRows int
	if err := raw.QueryRowContext(outboxCtx2,
		"SELECT COUNT(*) FROM outbox WHERE task_id = $1", raceDL,
	).Scan(&outboxRows); err != nil {
		t.Fatalf("count race outbox rows: %v", err)
	}
	if outboxRows != 1 {
		t.Fatalf("expected exactly 1 outbox row after concurrent replay, got %d", outboxRows)
	}

	raceTask, err := env.store.GetTask(ctx, raceDL)
	if err != nil {
		t.Fatalf("GetTask(race) failed: %v", err)
	}
	if raceTask.Status != domain.TaskStatusPending || raceTask.ReplayCount != 1 {
		t.Fatalf("unexpected raced task state: %+v", raceTask)
	}
}

func TestStore_ReplayDeadLettersSelectionAndDisabledSummary(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	ctx := context.Background()
	replayAt := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	t.Run("global_order_and_disabled_summary", func(t *testing.T) {
		epA := mustCreateTestEndpoint(t, env.store, "batch-a")
		epB := mustCreateTestEndpoint(t, env.store, "batch-b")
		mustDisableEndpoint(t, env.store, epB)

		t0 := replayAt.Add(-3 * time.Minute)
		t1 := replayAt.Add(-2 * time.Minute)
		t2 := replayAt.Add(-time.Minute)

		dlA1 := insertTaskRow(t, raw, epA.ID, "dl-a-1", "DEAD_LETTER", t0, t0, &t0)
		dlA2 := insertTaskRow(t, raw, epA.ID, "dl-a-2", "DEAD_LETTER", t2, t2, &t2)
		dlB1 := insertTaskRow(t, raw, epB.ID, "dl-b-1", "DEAD_LETTER", t1, t1, &t1)
		insertTaskRow(t, raw, epA.ID, "pending-a", "PENDING", t1, t1, nil)
		completedT1 := t1
		insertTaskRow(t, raw, epA.ID, "succ-a", "SUCCEEDED", t1, t1, &completedT1)

		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters failed: %v", err)
		}
		// 先进死信先重放：completed_at ASC, id ASC；禁用端点死信只汇总不重放。
		if !equalIDs(res.TaskIDs, []uuid.UUID{dlA1, dlA2}) {
			t.Fatalf("unexpected replayed ids: %v", res.TaskIDs)
		}
		if res.Truncated {
			t.Fatalf("unexpected truncation: %+v", res)
		}
		if len(res.SkippedDisabledEndpoints) != 1 {
			t.Fatalf("expected 1 skipped endpoint summary, got %+v", res.SkippedDisabledEndpoints)
		}
		skipped := res.SkippedDisabledEndpoints[0]
		if skipped.EndpointID != epB.ID || skipped.Name != "batch-b" || skipped.SkippedCount != 1 || skipped.SkippedCount != countDeadLetters(t, raw, epB.ID) {
			t.Fatalf("unexpected skipped summary: %+v", skipped)
		}
		// 禁用端点的死信保持 DEAD_LETTER 不被重放。
		if dlB1Task, err := env.store.GetTask(ctx, dlB1); err != nil || dlB1Task.Status != domain.TaskStatusDeadLetter || dlB1Task.ReplayCount != 0 {
			t.Fatalf("expected disabled-endpoint dead letter untouched, got %+v err=%v", dlB1Task, err)
		}
	})

	t.Run("from_to_closed_interval", func(t *testing.T) {
		epC := mustCreateTestEndpoint(t, env.store, "batch-c")

		from := replayAt.Add(-10 * time.Minute)
		to := replayAt.Add(-5 * time.Minute)

		dlBefore := insertTaskRow(t, raw, epC.ID, "dl-before", "DEAD_LETTER", from.Add(-time.Minute), from.Add(-time.Minute), ptrTime(from.Add(-time.Minute)))
		dlFrom := insertTaskRow(t, raw, epC.ID, "dl-from", "DEAD_LETTER", from, from, ptrTime(from))
		dlTo := insertTaskRow(t, raw, epC.ID, "dl-to", "DEAD_LETTER", to, to, ptrTime(to))
		dlAfter := insertTaskRow(t, raw, epC.ID, "dl-after", "DEAD_LETTER", to.Add(time.Minute), to.Add(time.Minute), ptrTime(to.Add(time.Minute)))

		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{From: ptrTime(from), To: ptrTime(to)}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters failed: %v", err)
		}
		if !equalIDs(res.TaskIDs, []uuid.UUID{dlFrom, dlTo}) {
			t.Fatalf("expected closed interval [from, to], got %v (before=%s after=%s)", res.TaskIDs, dlBefore, dlAfter)
		}
	})

	t.Run("task_ids_mode_skips_non_dead_letter_and_summarizes_disabled", func(t *testing.T) {
		epD := mustCreateTestEndpoint(t, env.store, "batch-d")
		epE := mustCreateTestEndpoint(t, env.store, "batch-e")
		mustDisableEndpoint(t, env.store, epE)

		dlD := insertTaskRow(t, raw, epD.ID, "dl-d", "DEAD_LETTER", replayAt.Add(-time.Minute), replayAt.Add(-time.Minute), ptrTime(replayAt.Add(-time.Minute)))
		pendingD := insertTaskRow(t, raw, epD.ID, "pending-d", "PENDING", replayAt.Add(-2*time.Minute), replayAt.Add(-2*time.Minute), nil)
		dlE := insertTaskRow(t, raw, epE.ID, "dl-e", "DEAD_LETTER", replayAt.Add(-3*time.Minute), replayAt.Add(-3*time.Minute), ptrTime(replayAt.Add(-3*time.Minute)))

		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{
			TaskIDs: []uuid.UUID{dlD, pendingD, dlE, uuid.New()},
		}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters failed: %v", err)
		}
		if !equalIDs(res.TaskIDs, []uuid.UUID{dlD}) {
			t.Fatalf("expected only dead letter on enabled endpoint replayed, got %v", res.TaskIDs)
		}
		if len(res.SkippedDisabledEndpoints) != 1 || res.SkippedDisabledEndpoints[0].EndpointID != epE.ID || res.SkippedDisabledEndpoints[0].SkippedCount != 1 {
			t.Fatalf("unexpected skipped summary: %+v", res.SkippedDisabledEndpoints)
		}
		if res.Truncated {
			t.Fatalf("task_ids mode must never be truncated: %+v", res)
		}
	})

	t.Run("explicit_endpoint_errors", func(t *testing.T) {
		epF := mustCreateTestEndpoint(t, env.store, "batch-f")
		epG := mustCreateTestEndpoint(t, env.store, "batch-g")
		mustDisableEndpoint(t, env.store, epG)

		if _, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{EndpointID: ptrUUID(uuid.New())}, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrEndpointNotFound) {
			t.Fatalf("expected ErrEndpointNotFound, got %v", err)
		}
		if _, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{EndpointID: &epG.ID}, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrEndpointDisabled) {
			t.Fatalf("expected ErrEndpointDisabled, got %v", err)
		}
		// 启用端点无死信：空结果成功返回，且复查不报错。
		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{EndpointID: &epF.ID}, 2*time.Hour, replayAt)
		if err != nil || len(res.TaskIDs) != 0 {
			t.Fatalf("expected empty success for enabled endpoint, got res=%+v err=%v", res, err)
		}
		if res.TaskIDs == nil || res.SkippedDisabledEndpoints == nil {
			t.Fatalf("expected non-nil empty slices, got %+v", res)
		}
	})

	t.Run("empty_enabled_batch_still_summarizes_disabled", func(t *testing.T) {
		epEnabledEmpty := mustCreateTestEndpoint(t, env.store, "batch-empty-enabled")
		epDisabled := mustCreateTestEndpoint(t, env.store, "batch-empty-disabled")
		mustDisableEndpoint(t, env.store, epDisabled)

		t0 := replayAt.Add(-100 * time.Minute)
		t1 := replayAt.Add(-99 * time.Minute)
		dlDisabled1 := insertTaskRow(t, raw, epDisabled.ID, "dl-empty-dis-1", "DEAD_LETTER", t0, t0, &t0)
		dlDisabled2 := insertTaskRow(t, raw, epDisabled.ID, "dl-empty-dis-2", "DEAD_LETTER", t1, t1, &t1)
		// 启用端点只有非死信行：锁定扫描为空，但禁用端点死信仍必须被汇总。
		// 用独立时间窗隔离前序子场景残留的启用端点死信。
		insertTaskRow(t, raw, epEnabledEmpty.ID, "dl-empty-pending", "PENDING", t0, t0, nil)

		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{From: ptrTime(t0), To: ptrTime(t1)}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters(global empty) failed: %v", err)
		}
		if len(res.TaskIDs) != 0 || res.TaskIDs == nil {
			t.Fatalf("expected non-nil empty TaskIDs, got %+v", res.TaskIDs)
		}
		if res.Truncated {
			t.Fatalf("unexpected truncation: %+v", res)
		}
		if len(res.SkippedDisabledEndpoints) != 1 {
			t.Fatalf("expected 1 skipped endpoint summary on empty batch, got %+v", res.SkippedDisabledEndpoints)
		}
		skipped := res.SkippedDisabledEndpoints[0]
		if skipped.EndpointID != epDisabled.ID || skipped.Name != "batch-empty-disabled" || skipped.SkippedCount != 2 {
			t.Fatalf("unexpected skipped summary: %+v", skipped)
		}

		// 勾选模式同样：选中禁用端点死信但无任何可重放行时仍返回准确汇总。
		res, err = env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{
			TaskIDs: []uuid.UUID{dlDisabled1, dlDisabled2},
		}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters(task_ids empty) failed: %v", err)
		}
		if len(res.TaskIDs) != 0 || res.Truncated {
			t.Fatalf("expected empty result without truncation, got %+v", res)
		}
		if len(res.SkippedDisabledEndpoints) != 1 || res.SkippedDisabledEndpoints[0].SkippedCount != 2 {
			t.Fatalf("expected skipped summary with 2 rows in task_ids mode, got %+v", res.SkippedDisabledEndpoints)
		}
	})

	t.Run("filter_validations", func(t *testing.T) {
		if _, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 0, replayAt); !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for zero window, got %v", err)
		}
		if _, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{TaskIDs: []uuid.UUID{}}, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for empty task ids, got %v", err)
		}
		tooMany := make([]uuid.UUID, domain.MaxDeadLetterReplayBatch+1)
		for i := range tooMany {
			tooMany[i] = uuid.New()
		}
		if _, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{TaskIDs: tooMany}, 2*time.Hour, replayAt); !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for oversized task ids, got %v", err)
		}
	})
}

func ptrTime(ts time.Time) *time.Time {
	return &ts
}

func ptrUUID(id uuid.UUID) *uuid.UUID {
	return &id
}

func countDeadLetters(t *testing.T, db *sql.DB, epID uuid.UUID) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var count int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM tasks WHERE endpoint_id = $1 AND status = 'DEAD_LETTER'", epID,
	).Scan(&count); err != nil {
		t.Fatalf("count dead letters: %v", err)
	}
	return count
}

func TestStore_ReplayDeadLettersSkipLockedAndTruncation(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	ctx := context.Background()
	replayAt := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)

	t.Run("external_lock_skips_locked_row_and_replays_rest", func(t *testing.T) {
		ep := mustCreateTestEndpoint(t, env.store, "skip-locked")

		t0 := replayAt.Add(-3 * time.Minute)
		t1 := replayAt.Add(-2 * time.Minute)
		t2 := replayAt.Add(-time.Minute)

		dlLocked := insertTaskRow(t, raw, ep.ID, "dl-locked", "DEAD_LETTER", t0, t0, &t0)
		dlFree1 := insertTaskRow(t, raw, ep.ID, "dl-free-1", "DEAD_LETTER", t1, t1, &t1)
		dlFree2 := insertTaskRow(t, raw, ep.ID, "dl-free-2", "DEAD_LETTER", t2, t2, &t2)

		// 外部事务先锁住最早的一条死信：lockTx 拥有独立连接，同步查询不阻塞本协程。
		lockTx, err := raw.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin external lock tx: %v", err)
		}
		t.Cleanup(func() { _ = lockTx.Rollback() })
		var lockedID uuid.UUID
		if err := lockTx.QueryRowContext(ctx,
			"SELECT id FROM tasks WHERE id = $1 FOR UPDATE", dlLocked,
		).Scan(&lockedID); err != nil {
			t.Fatalf("external lock query failed: %v", err)
		}

		// 批量重放不得被外部行锁阻塞：SKIP LOCKED 跳过被锁行并重放其余行。
		replayCtx, cancelReplay := context.WithTimeout(ctx, 5*time.Second)
		defer cancelReplay()
		res, err := env.store.ReplayDeadLetters(replayCtx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters blocked or failed under external lock: %v", err)
		}
		if !equalIDs(res.TaskIDs, []uuid.UUID{dlFree1, dlFree2}) {
			t.Fatalf("expected locked row skipped, got %v", res.TaskIDs)
		}
		if res.Truncated {
			t.Fatalf("unexpected truncation: %+v", res)
		}

		// 同步回滚释放行锁，确保后续重放不会与未完成的锁释放竞态。
		if err := lockTx.Rollback(); err != nil {
			t.Fatalf("rollback external lock tx: %v", err)
		}

		// 外部锁释放后补重放：仅剩被跳过的行。
		res, err = env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters after release failed: %v", err)
		}
		if !equalIDs(res.TaskIDs, []uuid.UUID{dlLocked}) {
			t.Fatalf("expected remaining locked row replayed after release, got %v", res.TaskIDs)
		}
	})

	t.Run("endpoints_row_lock_does_not_block_batch_replay", func(t *testing.T) {
		ep := mustCreateTestEndpoint(t, env.store, "skip-locked-endpoint-only")

		t0 := replayAt.Add(-2 * time.Minute)
		dl1 := insertTaskRow(t, raw, ep.ID, "dl-ep-locked-1", "DEAD_LETTER", t0, t0, &t0)

		// 外部事务锁住 endpoints 行（FOR NO KEY UPDATE）：批量重放只锁 tasks 表，不得被阻塞。
		lockTx, err := raw.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin external endpoint lock tx: %v", err)
		}
		t.Cleanup(func() { _ = lockTx.Rollback() })
		var lockedEndpointID uuid.UUID
		if err := lockTx.QueryRowContext(ctx,
			"SELECT id FROM endpoints WHERE id = $1 FOR NO KEY UPDATE", ep.ID,
		).Scan(&lockedEndpointID); err != nil {
			t.Fatalf("external endpoint lock query failed: %v", err)
		}

		replayCtx, cancelReplay := context.WithTimeout(ctx, 5*time.Second)
		defer cancelReplay()
		res, err := env.store.ReplayDeadLetters(replayCtx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters must not block on endpoints row lock: %v", err)
		}
		if !equalIDs(res.TaskIDs, []uuid.UUID{dl1}) {
			t.Fatalf("expected dead letter replayed under endpoint row lock, got %v", res.TaskIDs)
		}

		if err := lockTx.Rollback(); err != nil {
			t.Fatalf("rollback external endpoint lock tx: %v", err)
		}
	})

	t.Run("concurrent_batches_do_not_block_and_split_rows", func(t *testing.T) {
		ep := mustCreateTestEndpoint(t, env.store, "skip-locked-concurrent")

		var ids []uuid.UUID
		for i := range 4 {
			completed := replayAt.Add(-time.Duration(4-i) * time.Minute)
			ids = append(ids, insertTaskRow(t, raw, ep.ID, fmt.Sprintf("dl-conc-%d", i), "DEAD_LETTER", completed, completed, &completed))
		}

		start := make(chan struct{})
		results := make([]domain.DeadLetterReplayResult, 2)
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i := range 2 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				results[idx], errs[idx] = env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
			}(i)
		}
		close(start)
		wg.Wait()

		for i := range 2 {
			if errs[i] != nil {
				t.Fatalf("concurrent replay %d failed: %v", i, errs[i])
			}
		}
		seen := make(map[uuid.UUID]int)
		for i := range 2 {
			for _, id := range results[i].TaskIDs {
				seen[id]++
			}
		}
		if len(seen) != len(ids) {
			t.Fatalf("expected %d unique replayed rows across concurrent batches, got %d", len(ids), len(seen))
		}
		for _, id := range ids {
			if seen[id] != 1 {
				t.Fatalf("row %s replayed %d times across concurrent batches", id, seen[id])
			}
		}
	})

	t.Run("truncation_at_batch_boundary", func(t *testing.T) {
		ep := mustCreateTestEndpoint(t, env.store, "trunc-enabled")
		epDisabled := mustCreateTestEndpoint(t, env.store, "trunc-disabled")
		mustDisableEndpoint(t, env.store, epDisabled)

		seedCtx, cancelSeed := context.WithTimeout(ctx, 30*time.Second)
		defer cancelSeed()
		if _, err := raw.ExecContext(seedCtx, `
			INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
			SELECT gen_random_uuid(), $1, 'trunc-' || g, '\x7b7d'::bytea, 'seed', '{}'::jsonb, 'DEAD_LETTER', 1, 6, now(), now() + interval '1 hour', '', 0, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval
			FROM generate_series(1, 500) g
		`, ep.ID); err != nil {
			t.Fatalf("seed 500 dead letters failed: %v", err)
		}
		if _, err := raw.ExecContext(seedCtx, `
			INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
			SELECT gen_random_uuid(), $1, 'trunc-dis-' || g, '\x7b7d'::bytea, 'seed', '{}'::jsonb, 'DEAD_LETTER', 1, 6, now(), now() + interval '1 hour', '', 0, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval
			FROM generate_series(1, 3) g
		`, epDisabled.ID); err != nil {
			t.Fatalf("seed disabled dead letters failed: %v", err)
		}

		// 整批恰好 500：无剩余可重放死信，truncated=false 且返回禁用汇总。
		res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters(500) failed: %v", err)
		}
		if len(res.TaskIDs) != domain.MaxDeadLetterReplayBatch || res.Truncated {
			t.Fatalf("expected full batch without truncation, got len=%d truncated=%v", len(res.TaskIDs), res.Truncated)
		}
		if len(res.SkippedDisabledEndpoints) != 1 || res.SkippedDisabledEndpoints[0].SkippedCount != 3 {
			t.Fatalf("expected disabled summary with 3 skipped, got %+v", res.SkippedDisabledEndpoints)
		}

		// 第二组 501 条启用端点死信：第一批 500 条截断为 truncated=true，按契约不返回禁用汇总。
		if _, err := raw.ExecContext(seedCtx, `
			INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
			SELECT gen_random_uuid(), $1, 'trunc-b-' || g, '\x7b7d'::bytea, 'seed', '{}'::jsonb, 'DEAD_LETTER', 1, 6, now(), now() + interval '1 hour', '', 0, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval, now() - (g || ' minutes')::interval
			FROM generate_series(1, 501) g
		`, ep.ID); err != nil {
			t.Fatalf("seed 501 dead letters failed: %v", err)
		}
		res, err = env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters(truncated) failed: %v", err)
		}
		if len(res.TaskIDs) != domain.MaxDeadLetterReplayBatch || !res.Truncated {
			t.Fatalf("expected truncated batch of 500, got len=%d truncated=%v", len(res.TaskIDs), res.Truncated)
		}
		if len(res.SkippedDisabledEndpoints) != 0 {
			t.Fatalf("expected empty disabled summary on truncation, got %+v", res.SkippedDisabledEndpoints)
		}

		// 第二批仅剩 1 条：truncated=false 且恢复返回禁用汇总。
		res, err = env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("ReplayDeadLetters(second batch) failed: %v", err)
		}
		if len(res.TaskIDs) != 1 || res.Truncated {
			t.Fatalf("expected final batch of 1 without truncation, got len=%d truncated=%v", len(res.TaskIDs), res.Truncated)
		}
		if len(res.SkippedDisabledEndpoints) != 1 || res.SkippedDisabledEndpoints[0].SkippedCount != 3 {
			t.Fatalf("expected disabled summary restored in final batch, got %+v", res.SkippedDisabledEndpoints)
		}

		if countDeadLetters(t, raw, ep.ID) != 0 {
			t.Fatalf("expected no remaining enabled dead letters")
		}
	})
}

func TestStore_ReplayMigrationRoundtripAndIndexPlans(t *testing.T) {
	env := setupIsolatedPG(t)
	ctx := context.Background()

	migDB, err := sql.Open("pgx", env.dsn)
	if err != nil {
		t.Fatalf("open migration connection: %v", err)
	}
	t.Cleanup(func() {
		_ = migDB.Close()
	})
	provider, err := goose.NewProvider(goose.DialectPostgres, migDB, migrations.FS)
	if err != nil {
		t.Fatalf("create goose provider: %v", err)
	}

	newIndexes := []string{
		"tasks_list_created_idx",
		"tasks_list_status_created_idx",
		"tasks_list_endpoint_created_idx",
		"tasks_list_endpoint_status_created_idx",
		"tasks_dlq_endpoint_completed_idx",
		"tasks_dlq_completed_idx",
	}

	if !allIndexesPresent(t, migDB, newIndexes) {
		t.Fatal("expected all 0003 indexes present after initial Up")
	}

	// DownTo(2)：仅撤销 0003，0002 的 tasks_reconcile_idx 必须保留。
	if _, err := provider.DownTo(ctx, 2); err != nil {
		t.Fatalf("goose DownTo(2) failed: %v", err)
	}
	if allIndexesPresent(t, migDB, newIndexes) {
		t.Fatal("expected 0003 indexes dropped after DownTo(2)")
	}
	if !indexExists(t, migDB, "tasks_reconcile_idx") {
		t.Fatal("expected tasks_reconcile_idx retained after DownTo(2)")
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("goose re-Up failed: %v", err)
	}
	if !allIndexesPresent(t, migDB, newIndexes) {
		t.Fatal("expected 0003 indexes recreated after re-Up")
	}

	// 造数：充分历史行让优化器倾向新索引；死信分散在启用与禁用端点上。
	raw := openReplayRawConn(t, env)
	epList := mustCreateTestEndpoint(t, env.store, "plan-list")
	epDLQ1 := mustCreateTestEndpoint(t, env.store, "plan-dlq-1")
	epDLQ2 := mustCreateTestEndpoint(t, env.store, "plan-dlq-2")
	epDisabled := mustCreateTestEndpoint(t, env.store, "plan-dlq-disabled")
	mustDisableEndpoint(t, env.store, epDisabled)

	seedCtx, cancelSeed := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSeed()
	if _, err := raw.ExecContext(seedCtx, `
		INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
		SELECT gen_random_uuid(), $1, 'hist-' || g, '\x7b7d'::bytea, 'seed', '{}'::jsonb, 'SUCCEEDED', 1, 6, now() - interval '1 hour', now() + interval '1 hour', '', 0,
		       now() - ((g * 7) || ' seconds')::interval, now() - ((g * 7) || ' seconds')::interval, now() - ((g * 7) || ' seconds')::interval
		FROM generate_series(1, 2000) g
	`, epList.ID); err != nil {
		t.Fatalf("seed history rows failed: %v", err)
	}
	for i, epID := range []uuid.UUID{epDLQ1.ID, epDLQ2.ID, epDisabled.ID} {
		if _, err := raw.ExecContext(seedCtx, `
			INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, headers, status, attempt, max_attempts, next_run_at, deadline_at, last_error, replay_count, created_at, updated_at, completed_at)
			SELECT gen_random_uuid(), $1, 'dlq-' || $2::text || '-' || g, '\x7b7d'::bytea, 'seed', '{}'::jsonb, 'DEAD_LETTER', 1, 6, now(), now() + interval '1 hour', '', 0,
			       now() - ((g * 11) || ' seconds')::interval, now() - ((g * 11) || ' seconds')::interval, now() - ((g * 11) || ' seconds')::interval
			FROM generate_series(1, $3) g
		`, epID, fmt.Sprint(i+1), 60); err != nil {
			t.Fatalf("seed dead letter rows failed: %v", err)
		}
	}
	if _, err := raw.ExecContext(seedCtx, "ANALYZE tasks"); err != nil {
		t.Fatalf("analyze tasks failed: %v", err)
	}

	// 通用计划下 PREPARE + EXPLAIN：断言 4 种列表查询与 2 种死信查询分别命中对应新索引。
	planCtx, cancelPlan := context.WithTimeout(ctx, 30*time.Second)
	defer cancelPlan()
	planConn, err := raw.Conn(planCtx)
	if err != nil {
		t.Fatalf("acquire plan connection: %v", err)
	}
	defer func() {
		_ = planConn.Close()
	}()
	if _, err := planConn.ExecContext(planCtx, "SET plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatalf("set plan_cache_mode failed: %v", err)
	}

	plans := []struct {
		name      string
		prepare   string
		execute   string
		wantIndex string
	}{
		{
			name:      "list_all",
			prepare:   "PREPARE list_all (int) AS SELECT id FROM tasks ORDER BY created_at DESC, id DESC LIMIT $1",
			execute:   "EXPLAIN (FORMAT text) EXECUTE list_all(50)",
			wantIndex: "tasks_list_created_idx",
		},
		{
			name:      "list_status",
			prepare:   "PREPARE list_status (text, int) AS SELECT id FROM tasks WHERE status = $1 ORDER BY created_at DESC, id DESC LIMIT $2",
			execute:   "EXPLAIN (FORMAT text) EXECUTE list_status('DEAD_LETTER', 50)",
			wantIndex: "tasks_list_status_created_idx",
		},
		{
			name:      "list_endpoint",
			prepare:   "PREPARE list_endpoint (uuid, int) AS SELECT id FROM tasks WHERE endpoint_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2",
			execute:   "EXPLAIN (FORMAT text) EXECUTE list_endpoint('" + epList.ID.String() + "', 50)",
			wantIndex: "tasks_list_endpoint_created_idx",
		},
		{
			name:      "list_endpoint_status",
			prepare:   "PREPARE list_endpoint_status (uuid, text, int) AS SELECT id FROM tasks WHERE endpoint_id = $1 AND status = $2 ORDER BY created_at DESC, id DESC LIMIT $3",
			execute:   "EXPLAIN (FORMAT text) EXECUTE list_endpoint_status('" + epList.ID.String() + "', 'SUCCEEDED', 50)",
			wantIndex: "tasks_list_endpoint_status_created_idx",
		},
		{
			name: "dlq_all",
			prepare: "PREPARE dlq_all (int) AS SELECT tasks.id FROM tasks JOIN endpoints ON endpoints.id = tasks.endpoint_id " +
				"WHERE endpoints.enabled = TRUE AND tasks.status = 'DEAD_LETTER' ORDER BY tasks.completed_at ASC, tasks.id ASC LIMIT $1",
			execute:   "EXPLAIN (FORMAT text) EXECUTE dlq_all(500)",
			wantIndex: "tasks_dlq_completed_idx",
		},
		{
			name: "dlq_endpoint",
			prepare: "PREPARE dlq_endpoint (uuid, int) AS SELECT tasks.id FROM tasks JOIN endpoints ON endpoints.id = tasks.endpoint_id " +
				"WHERE endpoints.enabled = TRUE AND tasks.status = 'DEAD_LETTER' AND tasks.endpoint_id = $1 ORDER BY tasks.completed_at ASC, tasks.id ASC LIMIT $2",
			execute:   "EXPLAIN (FORMAT text) EXECUTE dlq_endpoint('" + epDLQ1.ID.String() + "', 500)",
			wantIndex: "tasks_dlq_endpoint_completed_idx",
		},
	}

	for _, plan := range plans {
		t.Run(plan.name, func(t *testing.T) {
			if _, err := planConn.ExecContext(planCtx, plan.prepare); err != nil {
				t.Fatalf("PREPARE %s failed: %v", plan.name, err)
			}
			rows, err := planConn.QueryContext(planCtx, plan.execute)
			if err != nil {
				t.Fatalf("EXPLAIN %s failed: %v", plan.name, err)
			}
			defer func() {
				_ = rows.Close()
			}()
			var planLines []string
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatalf("scan explain line failed: %v", err)
				}
				planLines = append(planLines, line)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("iterate explain rows failed: %v", err)
			}
			joined := strings.Join(planLines, "\n")
			if !strings.Contains(joined, plan.wantIndex) {
				t.Fatalf("generic plan for %s missed %s:\n%s", plan.name, plan.wantIndex, joined)
			}
		})
	}
}

func indexExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var count int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM pg_indexes WHERE indexname = $1", name,
	).Scan(&count); err != nil {
		t.Fatalf("query pg_indexes failed: %v", err)
	}
	return count == 1
}

func allIndexesPresent(t *testing.T, db *sql.DB, names []string) bool {
	t.Helper()
	for _, name := range names {
		if !indexExists(t, db, name) {
			return false
		}
	}
	return true
}
