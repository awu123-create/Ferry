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

	"github.com/awu123-create/ferry/internal/infra/pg"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/migrations"
)

// ClaimAndDispatch*Outbox 抢占事务包含外部回调，全部调用统一绑定明确测试截止时间，
// 非法 limit 与缺失截止时间由 TestStore_ClaimAndDispatchOutboxRejectsInvalidArguments 显式断言。

func TestStore_OutboxSkipLockedRollbackAndListenNotify(t *testing.T) {
	store := openIsolatedStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ep := mustCreateTestEndpoint(t, store, "relay")

	// 先建立专用 LISTEN 连接，避免首次 LISTEN 初始化与插入触发器竞争。
	initCtx, cancelInit := context.WithTimeout(ctx, 100*time.Millisecond)
	_ = store.WaitForOutboxNotification(initCtx)
	cancelInit()

	notifyErrCh := make(chan error, 1)
	go func() {
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		notifyErrCh <- store.WaitForOutboxNotification(waitCtx)
	}()

	// 插入 6 条立即任务（触发 outbox_notify_trg 并生成 6 行 outbox）。
	expectedIDs := make(map[uuid.UUID]struct{}, 6)
	for i := range 6 {
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: fmt.Sprintf("outbox-%d", i),
			RawPayload:     []byte(`{"n":1}`),
			MaxAttempts:    1,
			DefaultWindow:  time.Hour,
			Now:            time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("NewTask failed: %v", err)
		}
		if _, err := store.CreateTaskIdempotent(ctx, task); err != nil {
			t.Fatalf("CreateTaskIdempotent failed: %v", err)
		}
		expectedIDs[task.ID] = struct{}{}
	}

	if err := <-notifyErrCh; err != nil {
		t.Fatalf("expected LISTEN/NOTIFY wakeup from outbox trigger, got %v", err)
	}

	// 验证回调返回错误时事务回滚，outbox 行不被删除。
	boom := errors.New("kafka down")
	if _, err := store.ClaimAndDispatchImmediateOutbox(ctx, time.Now().UTC(), 2, func(_ context.Context, _ []uuid.UUID) error {
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("expected callback error propagated, got %v", err)
	}

	// 两个并发 Relay 各抢占 3 条，通过同步栅栏确保两事务同时持锁，验证 SKIP LOCKED 零重叠。
	bothEntered := make(chan struct{}, 2)
	releaseBoth := make(chan struct{})
	var mu sync.Mutex
	claimed := make(map[uuid.UUID]int)

	var wg sync.WaitGroup
	claimErrs := make([]error, 2)
	claimCounts := make([]int, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			n, err := store.ClaimAndDispatchImmediateOutbox(ctx, time.Now().UTC(), 3, func(_ context.Context, taskIDs []uuid.UUID) error {
				bothEntered <- struct{}{}
				<-releaseBoth
				mu.Lock()
				for _, id := range taskIDs {
					claimed[id]++
				}
				mu.Unlock()
				return nil
			})
			claimCounts[idx] = n
			claimErrs[idx] = err
		}(i)
	}

	for range 2 {
		select {
		case <-bothEntered:
		case <-time.After(3 * time.Second):
			close(releaseBoth)
			t.Fatal("timed out waiting for both SKIP LOCKED transactions to hold locks concurrently")
		}
	}
	close(releaseBoth)
	wg.Wait()

	for i := range 2 {
		if claimErrs[i] != nil || claimCounts[i] != 3 {
			t.Fatalf("worker %d claim count=%d err=%v", i, claimCounts[i], claimErrs[i])
		}
	}
	if len(claimed) != len(expectedIDs) {
		t.Fatalf("expected %d unique claimed tasks, got %d", len(expectedIDs), len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("task %s claimed %d times under SKIP LOCKED", id, count)
		}
	}

	// 再次抢占应返回 0，确认已派发行被物理删除。
	remaining, err := store.ClaimAndDispatchImmediateOutbox(ctx, time.Now().UTC(), 10, func(_ context.Context, _ []uuid.UUID) error {
		t.Fatal("dispatch should not be called when outbox is empty")
		return nil
	})
	if err != nil || remaining != 0 {
		t.Fatalf("expected empty outbox after delete, got remaining=%d err=%v", remaining, err)
	}
}

func TestStore_OutboxDualChannelIsolationAndDueTakeover(t *testing.T) {
	store := openIsolatedStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ep := mustCreateTestEndpoint(t, store, "dual-channel")

	baseNow := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	immDeliverAt := baseNow.Add(-time.Second)
	shortFuture := baseNow.Add(5 * time.Second)
	farFuture := baseNow.Add(2 * time.Minute)

	createTask := func(key string, deliverAt time.Time) domain.Task {
		t.Helper()
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: key,
			RawPayload:     []byte(`{"k":1}`),
			DeliverAt:      &deliverAt,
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

	immTask := createTask("imm-1", immDeliverAt)
	shortTask := createTask("short-future-1", shortFuture)
	farTask := createTask("far-future-1", farFuture)

	// 1. 延迟通道报错回滚（模拟 Redis 不可用）期间，立即通道仍可独立搬运并物理删除立即行，互不阻塞。
	redisBoom := errors.New("redis unavailable")
	if _, err := store.ClaimAndDispatchDelayedOutbox(ctx, baseNow, 10, func(_ context.Context, items []domain.OutboxItem) error {
		if len(items) != 2 {
			t.Errorf("expected 2 delayed outbox items, got %d", len(items))
		}
		return redisBoom
	}); !errors.Is(err, redisBoom) {
		t.Fatalf("expected delayed dispatch error propagated, got %v", err)
	}

	var gotImm []uuid.UUID
	claimedImm, err := store.ClaimAndDispatchImmediateOutbox(ctx, baseNow, 10, func(_ context.Context, ids []uuid.UUID) error {
		gotImm = append(gotImm, ids...)
		return nil
	})
	if err != nil || claimedImm != 1 || len(gotImm) != 1 || gotImm[0] != immTask.ID {
		t.Fatalf("expected immediate channel to claim [%s], got count=%d ids=%v err=%v", immTask.ID, claimedImm, gotImm, err)
	}

	// 2. 时间推进至 shortFuture 之后：此前滞留的 shortTask 自动由立即通道接管，farTask 仍由延迟通道领取。
	afterShort := shortFuture.Add(time.Second)
	var takeoverIDs []uuid.UUID
	claimedTakeover, err := store.ClaimAndDispatchImmediateOutbox(ctx, afterShort, 10, func(_ context.Context, ids []uuid.UUID) error {
		takeoverIDs = append(takeoverIDs, ids...)
		return nil
	})
	if err != nil || claimedTakeover != 1 || len(takeoverIDs) != 1 || takeoverIDs[0] != shortTask.ID {
		t.Fatalf("expected immediate channel takeover [%s], got count=%d ids=%v err=%v", shortTask.ID, claimedTakeover, takeoverIDs, err)
	}

	var delayedItems []domain.OutboxItem
	claimedDelayed, err := store.ClaimAndDispatchDelayedOutbox(ctx, afterShort, 10, func(_ context.Context, items []domain.OutboxItem) error {
		delayedItems = append(delayedItems, items...)
		return nil
	})
	if err != nil || claimedDelayed != 1 || len(delayedItems) != 1 {
		t.Fatalf("expected delayed channel to claim 1 item, got count=%d items=%+v err=%v", claimedDelayed, delayedItems, err)
	}
	if delayedItems[0].TaskID != farTask.ID || !delayedItems[0].DeliverAt.Equal(farFuture) {
		t.Fatalf("unexpected delayed outbox item: got %+v want task=%s deliver_at=%v", delayedItems[0], farTask.ID, farFuture)
	}

	// 3. 回归验证：新建立即任务（deliver_at == created_at）即使因并发或时钟偏差晚于延迟通道 cutoff，
	// 也不得被延迟通道误抢进延迟池，必须保留给立即通道。
	skewedNow := afterShort.Add(5 * time.Minute)
	skewedImm, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "skewed-immediate-1",
		RawPayload:     []byte(`{"k":2}`),
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            skewedNow,
	})
	if err != nil {
		t.Fatalf("NewTask(skewedImm) failed: %v", err)
	}
	if _, err := store.CreateTaskIdempotent(ctx, skewedImm); err != nil {
		t.Fatalf("CreateTaskIdempotent(skewedImm) failed: %v", err)
	}
	stolen, err := store.ClaimAndDispatchDelayedOutbox(ctx, skewedNow.Add(-50*time.Millisecond), 10, func(_ context.Context, _ []domain.OutboxItem) error {
		t.Fatal("delayed channel must not claim immediate task under clock skew")
		return nil
	})
	if err != nil || stolen != 0 {
		t.Fatalf("expected 0 stolen immediate rows, got stolen=%d err=%v", stolen, err)
	}
	claimedSkewed, err := store.ClaimAndDispatchImmediateOutbox(ctx, skewedNow, 10, func(_ context.Context, ids []uuid.UUID) error {
		if len(ids) != 1 || ids[0] != skewedImm.ID {
			t.Errorf("expected immediate channel to claim [%s], got %v", skewedImm.ID, ids)
		}
		return nil
	})
	if err != nil || claimedSkewed != 1 {
		t.Fatalf("expected immediate channel to claim skewed immediate task, got count=%d err=%v", claimedSkewed, err)
	}

	// 4. 两条通道均已排空。
	remImm, err := store.ClaimAndDispatchImmediateOutbox(ctx, skewedNow.Add(time.Hour), 10, func(_ context.Context, _ []uuid.UUID) error {
		t.Fatal("unexpected remaining immediate outbox item")
		return nil
	})
	if err != nil || remImm != 0 {
		t.Fatalf("expected empty outbox, got remImm=%d err=%v", remImm, err)
	}
}

func TestStore_OutboxTaskIDIndexMigrationRoundtripAndDeletePlan(t *testing.T) {
	env := setupIsolatedPG(t)
	ctx := context.Background()

	// 1. 迁移往返：验证 0004 的 outbox_task_id_idx 随 Up/DownTo(0)/Up 正确创建与清理。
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

	if !assertIndexExists(t, migDB, "outbox_task_id_idx") {
		t.Fatal("expected outbox_task_id_idx present after initial Up")
	}
	if _, err := provider.DownTo(ctx, 0); err != nil {
		t.Fatalf("goose DownTo(0) failed: %v", err)
	}
	if assertIndexExists(t, migDB, "outbox_task_id_idx") {
		t.Fatal("expected outbox_task_id_idx dropped after DownTo(0)")
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("goose re-Up failed: %v", err)
	}
	if !assertIndexExists(t, migDB, "outbox_task_id_idx") {
		t.Fatal("expected outbox_task_id_idx recreated after re-Up")
	}

	// 2. 模拟 Redis 断连导致的延迟 outbox 积压，验证 CancelTask 对应的 DELETE FROM outbox WHERE task_id = $1
	//    在通用计划下命中 outbox_task_id_idx 而非全表扫描。
	ep := mustCreateTestEndpoint(t, env.store, "outbox-cancel-plan")
	seedCtx, cancelSeed := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSeed()

	if _, err := migDB.ExecContext(seedCtx, `
		WITH seeded AS (
			INSERT INTO tasks (id, endpoint_id, idempotency_key, payload, payload_sha256, request_sha256, status, next_run_at, deadline_at)
			SELECT gen_random_uuid(), $1, 'ob-plan-' || g, '\x7b7d'::bytea, 'seed', 'seed-req', 'PENDING', now() + interval '1 hour', now() + interval '3 hour'
			FROM generate_series(1, 1500) g
			RETURNING id, next_run_at
		)
		INSERT INTO outbox (task_id, deliver_at)
		SELECT id, next_run_at FROM seeded
	`, ep.ID); err != nil {
		t.Fatalf("seed backlog outbox rows failed: %v", err)
	}
	if _, err := migDB.ExecContext(seedCtx, "ANALYZE outbox"); err != nil {
		t.Fatalf("ANALYZE outbox failed: %v", err)
	}

	planCtx, cancelPlan := context.WithTimeout(ctx, 10*time.Second)
	defer cancelPlan()
	planConn, err := migDB.Conn(planCtx)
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
		PREPARE cancel_delete_outbox (uuid) AS
		DELETE FROM outbox WHERE task_id = $1
	`); err != nil {
		t.Fatalf("PREPARE cancel_delete_outbox failed: %v", err)
	}
	rows, err := planConn.QueryContext(planCtx,
		fmt.Sprintf("EXPLAIN (FORMAT text) EXECUTE cancel_delete_outbox('%s')", uuid.NewString()))
	if err != nil {
		t.Fatalf("EXPLAIN cancel_delete_outbox failed: %v", err)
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
	if !strings.Contains(joined, "outbox_task_id_idx") {
		t.Fatalf("generic plan missed outbox_task_id_idx:\n%s", joined)
	}
}

func TestStore_ClaimAndDispatchOutboxRejectsInvalidArguments(t *testing.T) {
	store := openIsolatedStore(t)
	now := time.Now().UTC()
	noop := func(_ context.Context, _ []uuid.UUID) error { return nil }

	deadlineCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := store.ClaimAndDispatchImmediateOutbox(deadlineCtx, now, 0, noop); err == nil {
		t.Fatal("expected error for non-positive limit on immediate channel")
	}
	if _, err := store.ClaimAndDispatchImmediateOutbox(context.Background(), now, 10, noop); err == nil {
		t.Fatal("expected error for ctx without deadline on immediate channel")
	}
	if _, err := store.ClaimAndDispatchDelayedOutbox(context.Background(), now, 10, func(_ context.Context, _ []domain.OutboxItem) error {
		return nil
	}); err == nil {
		t.Fatal("expected error for ctx without deadline on delayed channel")
	}
}

// findListenerPID 轮询捕获 LISTEN 专用连接的后端进程：完成 LISTEN 注册后其 query 列先显示
// 'LISTEN ...'，随后每个空闲探活周期被 pgx 的 '-- ping' 语句覆盖，两者都唯一标识该后端；
// exclude 用于跳过已被终止但行尚未从 pg_stat_activity 消失的旧后端。
func findListenerPID(t *testing.T, db *sql.DB, exclude ...int64) int64 {
	t.Helper()
	var pid int64
	waitForCond(t, 5*time.Second, "outbox listener backend visible in pg_stat_activity", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid()
			  AND (query LIKE 'LISTEN%' OR query = '-- ping')
			ORDER BY pid ASC
		`)
		if err != nil {
			return false
		}
		defer func() {
			_ = rows.Close()
		}()
		for rows.Next() {
			var candidate int64
			if err := rows.Scan(&candidate); err != nil {
				return false
			}
			blocked := false
			for _, old := range exclude {
				if candidate == old {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			pid = candidate
			return true
		}
		return false
	})
	return pid
}

func TestStore_OutboxListenerPingKeepaliveAndDeadBackendRecovery(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	store := env.store
	pg.SetOutboxListenerPingInterval(store, 50*time.Millisecond)
	ctx := context.Background()

	// 1. 建立监听连接：空闲期间周期 Ping 不产生误断，跨约 8 个探活周期后仍能正常接收 NOTIFY。
	listenerCtx, cancelListener := context.WithTimeout(ctx, 30*time.Second)
	defer cancelListener()
	notifyErr := make(chan error, 1)
	go func() {
		notifyErr <- store.WaitForOutboxNotification(listenerCtx)
	}()

	listenerPID := findListenerPID(t, raw)

	// 空闲静默约 8 个探活周期：期间不得误报错误或误销毁连接。
	time.Sleep(400 * time.Millisecond)
	select {
	case err := <-notifyErr:
		t.Fatalf("listener falsely disconnected during idle keepalive periods: %v", err)
	default:
	}

	if _, err := raw.ExecContext(ctx, "SELECT pg_notify('ferry_outbox', '')"); err != nil {
		t.Fatalf("pg_notify failed: %v", err)
	}
	select {
	case err := <-notifyErr:
		if err != nil {
			t.Fatalf("expected notification received on surviving listener connection, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for notification on surviving listener connection")
	}

	// 2. 杀死监听后端：探活周期内自动探知死链并返回错误触发 runListener 重建。
	killedCtx, cancelKilled := context.WithTimeout(ctx, 30*time.Second)
	defer cancelKilled()
	killedErr := make(chan error, 1)
	go func() {
		killedErr <- store.WaitForOutboxNotification(killedCtx)
	}()
	// 存活连接被下一轮复用：后端进程保持不变。
	killedPID := findListenerPID(t, raw)
	if killedPID != listenerPID {
		t.Fatalf("expected surviving listener backend %d to be reused, got pid %d", listenerPID, killedPID)
	}

	if _, err := raw.ExecContext(ctx, "SELECT pg_terminate_backend($1)", killedPID); err != nil {
		t.Fatalf("pg_terminate_backend failed: %v", err)
	}
	select {
	case err := <-killedErr:
		if err == nil {
			t.Fatal("expected error after listener backend was terminated")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out detecting dead listener backend via keepalive ping")
	}

	// 3. 重建连接并成功接收后续 NOTIFY。
	rebuiltCtx, cancelRebuilt := context.WithTimeout(ctx, 30*time.Second)
	defer cancelRebuilt()
	rebuiltErr := make(chan error, 1)
	go func() {
		rebuiltErr <- store.WaitForOutboxNotification(rebuiltCtx)
	}()
	// 重建必须换了一条新连接（新后端进程），排除已终止旧后端的残留行。
	if rebuiltPID := findListenerPID(t, raw, listenerPID, killedPID); rebuiltPID == killedPID {
		t.Fatalf("expected rebuilt listener to use a fresh backend, got same pid %d", rebuiltPID)
	}

	if _, err := raw.ExecContext(ctx, "SELECT pg_notify('ferry_outbox', '')"); err != nil {
		t.Fatalf("pg_notify after rebuild failed: %v", err)
	}
	select {
	case err := <-rebuiltErr:
		if err != nil {
			t.Fatalf("expected notification on rebuilt listener connection, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for notification on rebuilt listener connection")
	}

}
