package pg_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/migrations"
)

func TestStore_ReconcileMigrationRoundtripAndPartialIndexPlan(t *testing.T) {
	env := setupIsolatedPG(t)
	ctx := context.Background()

	// 1. 迁移往返：setup 已 Up 全部版本，这里整体 DownTo(0) 后重新 Up，
	//    验证 0002 的 tasks_reconcile_idx 随版本一起落盘与撤销。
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

	if !assertIndexExists(t, migDB, "tasks_reconcile_idx") {
		t.Fatal("expected tasks_reconcile_idx present after initial Up")
	}
	if _, err := provider.DownTo(ctx, 0); err != nil {
		t.Fatalf("goose DownTo(0) failed: %v", err)
	}
	if assertIndexExists(t, migDB, "tasks_reconcile_idx") {
		t.Fatal("expected tasks_reconcile_idx dropped after DownTo(0)")
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("goose re-Up failed: %v", err)
	}
	if !assertIndexExists(t, migDB, "tasks_reconcile_idx") {
		t.Fatal("expected tasks_reconcile_idx recreated after re-Up")
	}

	// 2. 造出体量可观的终态历史行，确保优化器在通用计划下也更倾向部分索引而非顺表扫。
	ep := mustCreateTestEndpoint(t, env.store, "reconcile-plan")
	rawConn, err := sql.Open("pgx", env.dsn)
	if err != nil {
		t.Fatalf("open raw seed connection: %v", err)
	}
	t.Cleanup(func() {
		_ = rawConn.Close()
	})

	seedCtx, cancelSeed := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSeed()
	if _, err := rawConn.ExecContext(seedCtx, `
		INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, request_sha256, status, next_run_at, deadline_at)
		SELECT gen_random_uuid(), $1, 'hist-' || g, '\x7b7d'::bytea, 'seed', 'seed-req', 'SUCCEEDED', now() - interval '1 hour', now() + interval '1 hour'
		FROM generate_series(1, 1200) g
	`, ep.ID); err != nil {
		t.Fatalf("seed terminal history rows failed: %v", err)
	}
	if _, err := rawConn.ExecContext(seedCtx, `
		INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, request_sha256, status, next_run_at, deadline_at)
		SELECT gen_random_uuid(), $1, 'recon-' || g, '\x7b7d'::bytea, 'seed', 'seed-req', 'PENDING', now() - interval '5 minutes', now() + interval '1 hour'
		FROM generate_series(1, 5) g
	`, ep.ID); err != nil {
		t.Fatalf("seed overdue pending rows failed: %v", err)
	}

	// 3. 连续调用跨过 PrepareStmt: true 第 5 次 custom plan 阈值，行为与排序保持稳定。
	cutoff := time.Now().UTC()
	var firstPage []domain.ReconcileCandidate
	for i := 0; i < 7; i++ {
		page, listErr := env.store.ListReconcileCandidates(ctx, cutoff, nil, 500)
		if listErr != nil {
			t.Fatalf("ListReconcileCandidates call %d failed: %v", i+1, listErr)
		}
		if len(page) != 5 {
			t.Fatalf("ListReconcileCandidates call %d returned %d rows, want 5 overdue PENDING", i+1, len(page))
		}
		for j := 1; j < len(page); j++ {
			if page[j-1].NextRunAt.After(page[j].NextRunAt) {
				t.Fatalf("candidates not ordered by next_run_at: %v then %v", page[j-1].NextRunAt, page[j].NextRunAt)
			}
		}
		if i == 0 {
			firstPage = page
		}
	}
	if len(firstPage) == 0 || !firstPage[0].DeadlineAt.After(firstPage[0].NextRunAt) {
		t.Fatalf("unexpected narrow projection values: %+v", firstPage[0])
	}

	// 4. 强制通用计划后 PREPARE + EXPLAIN：状态字面量与部分索引谓词严格一致，
	//    通用执行计划必须命中 tasks_reconcile_idx（参数化 status 时该索引会被丢弃）。
	planCtx, cancelPlan := context.WithTimeout(ctx, 10*time.Second)
	defer cancelPlan()
	planConn, err := rawConn.Conn(planCtx)
	if err != nil {
		t.Fatalf("acquire dedicated plan connection: %v", err)
	}
	defer func() {
		_ = planConn.Close()
	}()
	if _, err := planConn.ExecContext(planCtx, "SET plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatalf("set plan_cache_mode failed: %v", err)
	}
	if _, err := planConn.ExecContext(planCtx, `
		PREPARE reconcile_scan (timestamptz, int) AS
		SELECT id, next_run_at, deadline_at FROM tasks
		WHERE status IN ('PENDING', 'RETRYING') AND next_run_at <= $1
		ORDER BY next_run_at ASC, id ASC
		LIMIT $2
	`); err != nil {
		t.Fatalf("PREPARE reconcile_scan failed: %v", err)
	}
	rows, err := planConn.QueryContext(planCtx,
		"EXPLAIN (FORMAT text) EXECUTE reconcile_scan(now() - interval '10 minutes', 500)")
	if err != nil {
		t.Fatalf("EXPLAIN reconcile_scan failed: %v", err)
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
	if !strings.Contains(joined, "tasks_reconcile_idx") {
		t.Fatalf("generic plan missed tasks_reconcile_idx:\n%s", joined)
	}
}

func TestStore_ReconcileCursorPaginationAndAlignmentCAS(t *testing.T) {
	store := openIsolatedStore(t)
	ctx := context.Background()
	ep := mustCreateTestEndpoint(t, store, "reconcile-paging")

	baseNow := time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
	pastTie := baseNow.Add(-time.Hour).Truncate(time.Microsecond)
	noJitterBackoff := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}

	createPending := func(key string, deliverAt time.Time) domain.Task {
		t.Helper()
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: key,
			RawPayload:     []byte(`{"k":1}`),
			DeliverAt:      &deliverAt,
			MaxAttempts:    6,
			DefaultWindow:  2 * time.Hour,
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

	// 混合五种状态 + 未超期行 + 同 next_run_at 多 UUID。
	tie1 := createPending("tie-1", pastTie)
	tie2 := createPending("tie-2", pastTie)
	tie3 := createPending("tie-3", pastTie)
	future := createPending("future-1", baseNow.Add(time.Hour))

	retryTask := createPending("retry-1", pastTie.Add(-time.Minute))
	transitionRetry, err := retryTask.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:   500,
		DurationMs:   15,
		ErrorKind:    domain.AttemptErrorHTTP5xx,
		ErrorMessage: "HTTP 500",
	}, noJitterBackoff, pastTie)
	if err != nil {
		t.Fatalf("RecordOutcome(retry) failed: %v", err)
	}
	if _, err := store.SaveDeliveryOutcome(ctx, 0, 0, retryTask, transitionRetry.Attempt); err != nil {
		t.Fatalf("SaveDeliveryOutcome(retry) failed: %v", err)
	}

	okTask := createPending("ok-1", pastTie)
	transitionOK, err := okTask.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:      200,
		DurationMs:      10,
		ErrorKind:       domain.AttemptErrorNone,
		ResponseSnippet: "ok",
	}, noJitterBackoff, baseNow)
	if err != nil {
		t.Fatalf("RecordOutcome(ok) failed: %v", err)
	}
	if _, err := store.SaveDeliveryOutcome(ctx, 0, 0, okTask, transitionOK.Attempt); err != nil {
		t.Fatalf("SaveDeliveryOutcome(ok) failed: %v", err)
	}

	dlTask := createPending("dl-1", pastTie)
	transitionDL, err := dlTask.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:   400,
		DurationMs:   5,
		ErrorKind:    domain.AttemptErrorHTTP4xx,
		ErrorMessage: "HTTP 400",
	}, noJitterBackoff, baseNow)
	if err != nil {
		t.Fatalf("RecordOutcome(dl) failed: %v", err)
	}
	if _, err := store.SaveDeliveryOutcome(ctx, 0, 0, dlTask, transitionDL.Attempt); err != nil {
		t.Fatalf("SaveDeliveryOutcome(dl) failed: %v", err)
	}

	cancelSource := createPending("cancel-1", pastTie)
	if _, err := store.CancelTask(ctx, cancelSource.ID, baseNow); err != nil {
		t.Fatalf("CancelTask failed: %v", err)
	}

	// 期望扫描集：三条同毫秒 PENDING（按 id 升序）+ RETRYING（退避后 next_run_at = pastTie+5s，最晚但未超宽限）。
	wantRetry, err := store.GetTask(ctx, retryTask.ID)
	if err != nil {
		t.Fatalf("GetTask(retry) failed: %v", err)
	}
	if !wantRetry.NextRunAt.Equal(pastTie.Add(5 * time.Second)) {
		t.Fatalf("expected RETRYING next_run_at = pastTie+5s, got %v", wantRetry.NextRunAt)
	}
	canonical, err := store.ListReconcileCandidates(ctx, baseNow, nil, 10)
	if err != nil {
		t.Fatalf("ListReconcileCandidates(canonical) failed: %v", err)
	}
	if len(canonical) != 4 {
		t.Fatalf("expected 4 overdue in-flight candidates, got %d", len(canonical))
	}
	if canonical[3].ID != wantRetry.ID {
		t.Fatalf("expected RETRYING row last by latest next_run_at, got %s", canonical[3].ID)
	}
	// 未超期的未来任务不得混入扫描集。
	for _, cand := range canonical {
		if cand.ID == future.ID {
			t.Fatalf("future task %s must not be listed as overdue candidate", future.ID)
		}
	}
	tieIDs := []uuid.UUID{canonical[0].ID, canonical[1].ID, canonical[2].ID}
	for i := 1; i < 3; i++ {
		if tieIDs[i-1].String() >= tieIDs[i].String() {
			t.Fatalf("expected same-next_run_at ties ordered by id ASC, got %v", tieIDs)
		}
	}

	// BatchSize=2 完整翻页：无重复、无遗漏，顺序与 canonical 一致。
	var paged []domain.ReconcileCandidate
	var cursor *domain.ReconcileCursor
	for {
		page, pageErr := store.ListReconcileCandidates(ctx, baseNow, cursor, 2)
		if pageErr != nil {
			t.Fatalf("ListReconcileCandidates page failed: %v", pageErr)
		}
		if len(page) == 0 {
			break
		}
		paged = append(paged, page...)
		cursor = &domain.ReconcileCursor{
			NextRunAt: page[len(page)-1].NextRunAt,
			ID:        page[len(page)-1].ID,
		}
	}
	if len(paged) != len(canonical) {
		t.Fatalf("expected %d paged candidates, got %d", len(canonical), len(paged))
	}
	for i := range canonical {
		if paged[i].ID != canonical[i].ID {
			t.Fatalf("paged candidate %d = %s, want %s", i, paged[i].ID, canonical[i].ID)
		}
	}

	// limit 非法直接报参数错误。
	if _, err := store.ListReconcileCandidates(ctx, baseNow, nil, 0); err == nil {
		t.Fatal("expected error for limit <= 0")
	}

	// AlignReconciledNextRunAt：旧值精确匹配时更新成功并写 updated_at。
	target, err := store.GetTask(ctx, tie1.ID)
	if err != nil {
		t.Fatalf("GetTask(tie1) failed: %v", err)
	}
	newRunAt := target.NextRunAt.Add(10 * time.Second)
	applied, err := store.AlignReconciledNextRunAt(ctx, []domain.TaskNextRunAlignment{
		{ID: target.ID, ExpectedNextRunAt: target.NextRunAt, NewNextRunAt: newRunAt},
	}, baseNow)
	if err != nil || applied != 1 {
		t.Fatalf("expected 1 aligned row, got applied=%d err=%v", applied, err)
	}
	aligned, err := store.GetTask(ctx, tie1.ID)
	if err != nil {
		t.Fatalf("GetTask(aligned) failed: %v", err)
	}
	if !aligned.NextRunAt.Equal(newRunAt) || !aligned.UpdatedAt.Equal(baseNow) {
		t.Fatalf("unexpected aligned task: next_run_at=%v updated_at=%v", aligned.NextRunAt, aligned.UpdatedAt)
	}

	// 空切片直接返回。
	if n, err := store.AlignReconciledNextRunAt(ctx, nil, baseNow); err != nil || n != 0 {
		t.Fatalf("expected (0, nil) for empty alignments, got (%d, %v)", n, err)
	}

	// 旧值不匹配（并发已改写排期）：安全跳过不覆盖。
	stale, err := store.GetTask(ctx, tie2.ID)
	if err != nil {
		t.Fatalf("GetTask(tie2) failed: %v", err)
	}
	applied, err = store.AlignReconciledNextRunAt(ctx, []domain.TaskNextRunAlignment{
		{ID: stale.ID, ExpectedNextRunAt: stale.NextRunAt.Add(-time.Second), NewNextRunAt: stale.NextRunAt.Add(time.Minute)},
	}, baseNow)
	if err != nil || applied != 0 {
		t.Fatalf("expected 0 aligned rows for stale expected value, got applied=%d err=%v", applied, err)
	}

	// 终态任务即使传匹配旧值也不得被对齐复活。
	terminal, err := store.GetTask(ctx, okTask.ID)
	if err != nil {
		t.Fatalf("GetTask(okTask) failed: %v", err)
	}
	applied, err = store.AlignReconciledNextRunAt(ctx, []domain.TaskNextRunAlignment{
		{ID: terminal.ID, ExpectedNextRunAt: terminal.NextRunAt, NewNextRunAt: terminal.NextRunAt.Add(time.Minute)},
	}, baseNow)
	if err != nil || applied != 0 {
		t.Fatalf("expected 0 aligned rows for terminal task, got applied=%d err=%v", applied, err)
	}

	// 新时间未严格晚于旧值：条件更新直接不命中。
	equalTarget, err := store.GetTask(ctx, tie3.ID)
	if err != nil {
		t.Fatalf("GetTask(tie3) failed: %v", err)
	}
	applied, err = store.AlignReconciledNextRunAt(ctx, []domain.TaskNextRunAlignment{
		{ID: equalTarget.ID, ExpectedNextRunAt: equalTarget.NextRunAt, NewNextRunAt: equalTarget.NextRunAt},
		{ID: equalTarget.ID, ExpectedNextRunAt: equalTarget.NextRunAt, NewNextRunAt: equalTarget.NextRunAt.Add(-time.Second)},
	}, baseNow)
	if err != nil || applied != 0 {
		t.Fatalf("expected 0 aligned rows for non-later new value, got applied=%d err=%v", applied, err)
	}
}
