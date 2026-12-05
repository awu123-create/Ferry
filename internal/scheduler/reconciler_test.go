package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/scheduler"
)

type fakeReconcileStore struct {
	mu         sync.Mutex
	candidates []domain.ReconcileCandidate
	listErrs   []error
	listCalls  []fakeListCall
	alignErr   error
	alignCalls []fakeAlignCall
	// drainAfter 表示第 N 次成功返回候选页后清空候选集，让下一轮返回空页作为“本轮已完成”信号。
	drainAfter int

	onEmptyPage func()
}

type fakeListCall struct {
	at          time.Time
	cutoff      time.Time
	cursor      *domain.ReconcileCursor
	limit       int
	hasDeadline bool
	deadline    time.Time
}

type fakeAlignCall struct {
	items []domain.TaskNextRunAlignment
	now   time.Time
}

func (f *fakeReconcileStore) snapshotListCalls() []fakeListCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeListCall(nil), f.listCalls...)
}

func (f *fakeReconcileStore) snapshotAlignCalls() []fakeAlignCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeAlignCall(nil), f.alignCalls...)
}

// ListReconcileCandidates 模拟按 (next_run_at, id) 排序的键集分页：返回严格晚于 cursor 的前 limit 行。
func (f *fakeReconcileStore) ListReconcileCandidates(
	_ context.Context,
	cutoff time.Time,
	cursor *domain.ReconcileCursor,
	limit int,
) ([]domain.ReconcileCandidate, error) {
	at := time.Now()
	f.mu.Lock()
	if len(f.listErrs) > 0 {
		err := f.listErrs[0]
		f.listErrs = f.listErrs[1:]
		f.listCalls = append(f.listCalls, fakeListCall{at: at})
		f.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}

	var page []domain.ReconcileCandidate
	for _, cand := range f.candidates {
		if cursor != nil && !reconcileKeyAfter(cand, cursor) {
			continue
		}
		page = append(page, cand)
		if len(page) == limit {
			break
		}
	}
	f.listCalls = append(f.listCalls, fakeListCall{
		at:     at,
		cutoff: cutoff,
		cursor: cursor,
		limit:  limit,
	})
	if f.drainAfter > 0 && len(f.listCalls) >= f.drainAfter {
		f.candidates = nil
	}
	empty := len(page) == 0
	cb := f.onEmptyPage
	f.mu.Unlock()

	if empty && cb != nil {
		cb()
	}
	return page, nil
}

func reconcileKeyAfter(cand domain.ReconcileCandidate, cursor *domain.ReconcileCursor) bool {
	if !cand.NextRunAt.Equal(cursor.NextRunAt) {
		return cand.NextRunAt.After(cursor.NextRunAt)
	}
	return cand.ID.String() > cursor.ID.String()
}

func (f *fakeReconcileStore) AlignReconciledNextRunAt(
	_ context.Context,
	alignments []domain.TaskNextRunAlignment,
	now time.Time,
) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.alignCalls = append(f.alignCalls, fakeAlignCall{
		items: append([]domain.TaskNextRunAlignment(nil), alignments...),
		now:   now,
	})
	if f.alignErr != nil {
		return 0, f.alignErr
	}
	return len(alignments), nil
}

// listReconcileCandidatesWithDeadline 记录页级 ctx 截止时间，用于验证 PageTimeout 传递。
type deadlineRecordingStore struct {
	fakeReconcileStore
}

func (f *deadlineRecordingStore) ListReconcileCandidates(
	ctx context.Context,
	cutoff time.Time,
	cursor *domain.ReconcileCursor,
	limit int,
) ([]domain.ReconcileCandidate, error) {
	f.mu.Lock()
	f.listCalls = append(f.listCalls, fakeListCall{
		at:          time.Now(),
		cutoff:      cutoff,
		cursor:      cursor,
		limit:       limit,
		hasDeadline: true,
		deadline:    mustDeadline(ctx),
	})
	f.mu.Unlock()
	return nil, nil
}

func mustDeadline(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

type fakeReconcileQueue struct {
	mu         sync.Mutex
	states     map[uuid.UUID]domain.DelayedTaskState
	inspectErr error
	inspectIDs [][]uuid.UUID
	restoreErr error
	restored   [][]domain.ReconcileCandidate
}

func (f *fakeReconcileQueue) InspectDelayedTasks(_ context.Context, taskIDs []uuid.UUID) ([]domain.DelayedTaskState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inspectIDs = append(f.inspectIDs, append([]uuid.UUID(nil), taskIDs...))
	if f.inspectErr != nil {
		return nil, f.inspectErr
	}
	states := make([]domain.DelayedTaskState, len(taskIDs))
	for i, id := range taskIDs {
		if state, ok := f.states[id]; ok {
			states[i] = state
			continue
		}
		states[i] = domain.DelayedTaskState{TaskID: id}
	}
	return states, nil
}

func (f *fakeReconcileQueue) RestoreDelayedBatch(_ context.Context, candidates []domain.ReconcileCandidate) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.restoreErr != nil {
		return 0, f.restoreErr
	}
	f.restored = append(f.restored, append([]domain.ReconcileCandidate(nil), candidates...))
	return len(candidates), nil
}

// restoredIDs 汇总全部修复批次中的任务 ID，供按 ID 断言。
func (f *fakeReconcileQueue) restoredIDs() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []uuid.UUID
	for _, batch := range f.restored {
		for _, cand := range batch {
			ids = append(ids, cand.ID)
		}
	}
	return ids
}

func newTestReconciler(t *testing.T, store scheduler.ReconcileStore, queue scheduler.ReconcileQueue, cfg scheduler.ReconcilerConfig) *scheduler.Reconciler {
	t.Helper()
	r, err := scheduler.NewReconciler(zap.NewNop(), store, queue, cfg)
	if err != nil {
		t.Fatalf("NewReconciler failed: %v", err)
	}
	return r
}

func TestReconciler_ConstructorValidation(t *testing.T) {
	if _, err := scheduler.NewReconciler(zap.NewNop(), nil, &fakeReconcileQueue{}, scheduler.ReconcilerConfig{}); err == nil {
		t.Fatal("expected error when ReconcileStore is nil")
	}
	if _, err := scheduler.NewReconciler(zap.NewNop(), &fakeReconcileStore{}, nil, scheduler.ReconcilerConfig{}); err == nil {
		t.Fatal("expected error when ReconcileQueue is nil")
	}
	if _, err := scheduler.NewReconciler(zap.NewNop(), &fakeReconcileStore{}, &fakeReconcileQueue{}, scheduler.ReconcilerConfig{BatchSize: 1001}); err == nil {
		t.Fatal("expected error when BatchSize exceeds 1000")
	}
}

func TestReconciler_MultiPageCursorDrainKeepsRoundCutoffAndNoDupNoMiss(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	tieRunAt := fixedNow.Add(-2 * time.Hour)

	// 5 条超期在途任务：c2 与 c3 共享同一 next_run_at（不同 UUID），被 BatchSize=2 的页边界切开，
	// 验证按原始末行 (next_run_at, id) 翻页不漏单、不重复。
	var candidates []domain.ReconcileCandidate
	appendCand := func(runAt time.Time) domain.ReconcileCandidate {
		cand := domain.ReconcileCandidate{
			ID:         uuid.New(),
			NextRunAt:  runAt,
			DeadlineAt: fixedNow.Add(time.Hour),
		}
		candidates = append(candidates, cand)
		return cand
	}
	c1 := appendCand(tieRunAt.Add(-2 * time.Minute))
	c2 := appendCand(tieRunAt)
	c3 := appendCand(tieRunAt)
	c4 := appendCand(tieRunAt.Add(time.Minute))
	c5 := appendCand(tieRunAt.Add(2 * time.Minute))
	// 同毫秒的两条按 id 升序排入候选集，模拟数据库 (next_run_at, id) 排序。
	if c2.ID.String() > c3.ID.String() {
		candidates[1], candidates[2] = candidates[2], candidates[1]
		c2, c3 = c3, c2
	}

	store := &fakeReconcileStore{candidates: candidates, drainAfter: 3}
	queue := &fakeReconcileQueue{}
	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:    25 * time.Millisecond,
		Grace:       time.Hour,
		BatchSize:   2,
		PageTimeout: time.Second,
		Clock:       func() time.Time { return fixedNow },
	})

	// 单轮排空后 fake 返回空页即视为本轮完成。
	roundDone := make(chan struct{})
	var once sync.Once
	store.mu.Lock()
	store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
	store.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()
	select {
	case <-roundDone:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for reconcile round to drain all pages")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("expected clean nil exit, got %v", err)
	}

	calls := store.snapshotListCalls()
	// 三页排空 (2+2+1) + 一页空页作为本轮完成信号。
	if len(calls) != 4 {
		t.Fatalf("expected 3 list pages plus one empty signaling page, got %d", len(calls))
	}
	// 单轮 cutoff 固定：三次翻页使用同一个 roundNow - Grace。
	for i, call := range calls {
		if !call.cutoff.Equal(fixedNow.Add(-time.Hour)) {
			t.Fatalf("call %d cutoff = %v, want fixed %v", i, call.cutoff, fixedNow.Add(-time.Hour))
		}
	}
	// 翻页游标必须取自前一页最后一条原始候选行。
	if calls[1].cursor == nil || !calls[1].cursor.NextRunAt.Equal(c2.NextRunAt) || calls[1].cursor.ID != c2.ID {
		t.Fatalf("page 2 cursor = %+v, want (%v, %s)", calls[1].cursor, c2.NextRunAt, c2.ID)
	}
	if calls[2].cursor == nil || !calls[2].cursor.NextRunAt.Equal(c4.NextRunAt) || calls[2].cursor.ID != c4.ID {
		t.Fatalf("page 3 cursor = %+v, want (%v, %s)", calls[2].cursor, c4.NextRunAt, c4.ID)
	}

	// 全部 5 条恰好被探活一次：无重复、无遗漏、顺序保持 (next_run_at, id)。
	queue.mu.Lock()
	defer queue.mu.Unlock()
	var seen []uuid.UUID
	for _, ids := range queue.inspectIDs {
		seen = append(seen, ids...)
	}
	wantOrder := []uuid.UUID{c1.ID, c2.ID, c3.ID, c4.ID, c5.ID}
	if len(seen) != len(wantOrder) {
		t.Fatalf("expected %d inspected tasks, got %v", len(wantOrder), seen)
	}
	for i := range wantOrder {
		if seen[i] != wantOrder[i] {
			t.Fatalf("inspected order mismatch at %d: got %v want %v", i, seen[i], wantOrder[i])
		}
	}
	// 不在池中且无锁 -> 全部补回延迟池。
	if len(queue.restored) != 3 {
		t.Fatalf("expected 3 restore pages, got %d", len(queue.restored))
	}
	var restoredAll []uuid.UUID
	for _, batch := range queue.restored {
		for _, cand := range batch {
			restoredAll = append(restoredAll, cand.ID)
		}
	}
	if len(restoredAll) != len(wantOrder) {
		t.Fatalf("expected all %d tasks restored, got %v", len(wantOrder), restoredAll)
	}
}

func TestReconciler_AlignmentFiltersLeaseLockSameMillisecondAndDeadline(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	baseRunAt := fixedNow.Add(-time.Hour)

	newCand := func() domain.ReconcileCandidate {
		return domain.ReconcileCandidate{
			ID:         uuid.New(),
			NextRunAt:  baseRunAt,
			DeadlineAt: fixedNow.Add(time.Hour),
		}
	}

	// 亚毫秒尾数：CeilUnixMilli 后与池中分数同毫秒，不应触发无效更新。
	subMsCand := newCand()
	subMsCand.NextRunAt = baseRunAt.Add(500 * time.Microsecond)

	// 越过 Deadline 的池中排期：对齐会把任务推向已死区间，必须跳过。
	pastDeadlineCand := newCand()
	pastDeadlineCand.DeadlineAt = time.UnixMilli(domain.CeilUnixMilli(baseRunAt) + 2000).UTC()

	alignableCand := newCand()
	leasedCand := newCand()
	lockedCand := newCand()

	candidates := []domain.ReconcileCandidate{alignableCand, leasedCand, lockedCand, subMsCand, pastDeadlineCand}
	queue := &fakeReconcileQueue{states: map[uuid.UUID]domain.DelayedTaskState{
		alignableCand.ID: {
			TaskID:         alignableCand.ID,
			InDelayedPool:  true,
			ScoreUnixMilli: domain.CeilUnixMilli(alignableCand.NextRunAt) + 1500,
		},
		leasedCand.ID: {
			TaskID:              leasedCand.ID,
			InDelayedPool:       true,
			ScoreUnixMilli:      domain.CeilUnixMilli(leasedCand.NextRunAt) + 1500,
			ScheduleLeaseActive: true,
		},
		lockedCand.ID: {
			TaskID:          lockedCand.ID,
			InDelayedPool:   true,
			ScoreUnixMilli:  domain.CeilUnixMilli(lockedCand.NextRunAt) + 1500,
			ExecutionLocked: true,
		},
		subMsCand.ID: {
			TaskID:         subMsCand.ID,
			InDelayedPool:  true,
			ScoreUnixMilli: domain.CeilUnixMilli(subMsCand.NextRunAt),
		},
		pastDeadlineCand.ID: {
			TaskID:         pastDeadlineCand.ID,
			InDelayedPool:  true,
			ScoreUnixMilli: domain.CeilUnixMilli(pastDeadlineCand.NextRunAt) + 2000,
		},
	}}

	store := &fakeReconcileStore{candidates: candidates, drainAfter: 1}
	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:  25 * time.Millisecond,
		Grace:     time.Hour,
		BatchSize: 10,
		Clock:     func() time.Time { return fixedNow },
	})

	roundDone := make(chan struct{})
	var once sync.Once
	store.mu.Lock()
	store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
	store.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()
	select {
	case <-roundDone:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for alignment round to finish")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("expected clean nil exit, got %v", err)
	}

	aligns := store.snapshotAlignCalls()
	if len(aligns) != 1 || len(aligns[0].items) != 1 {
		t.Fatalf("expected exactly 1 alignment item, got %+v", aligns)
	}
	item := aligns[0].items[0]
	if item.ID != alignableCand.ID ||
		!item.ExpectedNextRunAt.Equal(alignableCand.NextRunAt) ||
		!item.NewNextRunAt.Equal(time.UnixMilli(domain.CeilUnixMilli(alignableCand.NextRunAt)+1500).UTC()) {
		t.Fatalf("unexpected alignment payload: %+v", item)
	}

	queue.mu.Lock()
	defer queue.mu.Unlock()
	if len(queue.restored) != 0 {
		t.Fatalf("expected no restore for in-pool tasks, got %v", queue.restored)
	}
}

func TestReconciler_MissingUnlockedRestoredAndLockedSkipped(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	missingUnlocked := domain.ReconcileCandidate{
		ID:         uuid.New(),
		NextRunAt:  fixedNow.Add(-time.Hour),
		DeadlineAt: fixedNow.Add(time.Hour),
	}
	missingLocked := domain.ReconcileCandidate{
		ID:         uuid.New(),
		NextRunAt:  fixedNow.Add(-time.Hour),
		DeadlineAt: fixedNow.Add(time.Hour),
	}
	inPool := domain.ReconcileCandidate{
		ID:         uuid.New(),
		NextRunAt:  fixedNow.Add(-time.Hour),
		DeadlineAt: fixedNow.Add(time.Hour),
	}

	store := &fakeReconcileStore{candidates: []domain.ReconcileCandidate{missingUnlocked, missingLocked, inPool}, drainAfter: 1}
	queue := &fakeReconcileQueue{states: map[uuid.UUID]domain.DelayedTaskState{
		missingUnlocked.ID: {TaskID: missingUnlocked.ID},
		missingLocked.ID:   {TaskID: missingLocked.ID, ExecutionLocked: true},
		inPool.ID: {
			TaskID:         inPool.ID,
			InDelayedPool:  true,
			ScoreUnixMilli: domain.CeilUnixMilli(inPool.NextRunAt),
		},
	}}

	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:  25 * time.Millisecond,
		Grace:     time.Hour,
		BatchSize: 10,
		Clock:     func() time.Time { return fixedNow },
	})

	roundDone := make(chan struct{})
	var once sync.Once
	store.mu.Lock()
	store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
	store.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()
	select {
	case <-roundDone:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for restore round to finish")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("expected clean nil exit, got %v", err)
	}

	restored := queue.restoredIDs()
	if len(restored) != 1 || restored[0] != missingUnlocked.ID {
		t.Fatalf("expected only the unlocked missing task restored, got %v", restored)
	}
}

func TestReconciler_PageTimeoutBoundsListContext(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	const pageTimeout = 150 * time.Millisecond

	store := &deadlineRecordingStore{}
	queue := &fakeReconcileQueue{}
	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:    25 * time.Millisecond,
		Grace:       time.Hour,
		BatchSize:   10,
		PageTimeout: pageTimeout,
		Clock:       func() time.Time { return fixedNow },
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()

	deadline, hasDeadline, calledAt := waitForFirstListDeadline(t, store)
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("expected clean nil exit, got %v", err)
	}
	if !hasDeadline {
		t.Fatal("expected page context to carry a deadline")
	}
	if budget := deadline.Sub(calledAt); budget <= 0 || budget > pageTimeout {
		t.Fatalf("page deadline budget %v not within (0, %v]", budget, pageTimeout)
	}
}

func waitForFirstListDeadline(t *testing.T, store *deadlineRecordingStore) (time.Time, bool, time.Time) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		calls := store.snapshotListCalls()
		if len(calls) > 0 {
			return calls[0].deadline, calls[0].hasDeadline, calls[0].at
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("timed out waiting for the first ListReconcileCandidates call")
	return time.Time{}, false, time.Time{}
}

func TestReconciler_RoundErrorsBackOffThenRecoverAfterCleanRound(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	id := uuid.New()
	store := &fakeReconcileStore{
		candidates: []domain.ReconcileCandidate{{
			ID:         id,
			NextRunAt:  fixedNow.Add(-time.Hour),
			DeadlineAt: fixedNow.Add(time.Hour),
		}},
		listErrs: []error{
			errors.New("pg unreachable 1"),
			errors.New("pg unreachable 2"),
		},
		drainAfter: 3,
	}
	queue := &fakeReconcileQueue{}

	// 第一次连续失败按 min(Interval, 1s) 起步指数退避；随后一轮无错排空把退避清零。
	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:        25 * time.Millisecond,
		Grace:           time.Hour,
		BatchSize:       10,
		ErrorBackoffCap: 200 * time.Millisecond,
		Clock:           func() time.Time { return fixedNow },
	})

	roundDone := make(chan struct{})
	var once sync.Once
	store.mu.Lock()
	store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
	store.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()
	select {
	case <-roundDone:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for reconciler to recover after round errors")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("expected clean nil exit, got %v", err)
	}

	calls := store.snapshotListCalls()
	// 两次失败调用 + 一次成功首页 + 一次空页收尾。
	if len(calls) < 4 {
		t.Fatalf("expected at least 4 list calls (2 failed + first page + empty page), got %d", len(calls))
	}
	gapAfterFail1 := calls[1].at.Sub(calls[0].at)
	gapAfterFail2 := calls[2].at.Sub(calls[1].at)
	// 基础退避 ~25ms、第二次翻倍 ~50ms（含 [0, 20%) 抖动，取下界留出调度误差）。
	if gapAfterFail1 < 20*time.Millisecond {
		t.Fatalf("expected first backoff >= ~25ms, got %v", gapAfterFail1)
	}
	if gapAfterFail2 < 45*time.Millisecond {
		t.Fatalf("expected second backoff >= ~50ms (doubled), got %v", gapAfterFail2)
	}

	restored := queue.restoredIDs()
	if len(restored) != 1 || restored[0] != id {
		t.Fatalf("expected the overdue task restored after recovery, got %v", restored)
	}
}

func TestReconciler_ParentCancelExitsCleanly(t *testing.T) {
	fixedNow := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	id := uuid.New()
	store := &fakeReconcileStore{
		candidates: []domain.ReconcileCandidate{{
			ID:         id,
			NextRunAt:  fixedNow.Add(-time.Hour),
			DeadlineAt: fixedNow.Add(time.Hour),
		}},
	}
	// 一直报错 + 长退避上限，模拟故障窗口；父 ctx 取消必须立即退出而不是等退避。
	store.listErrs = make([]error, 100)
	for i := range store.listErrs {
		store.listErrs[i] = fmt.Errorf("pg unreachable %d", i)
	}

	queue := &fakeReconcileQueue{}
	r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
		Interval:        25 * time.Millisecond,
		Grace:           time.Hour,
		BatchSize:       10,
		ErrorBackoffCap: 30 * time.Second,
		Clock:           func() time.Time { return fixedNow },
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()

	// 等到至少一次列表调用后再取消，证明循环确实已启动。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(store.snapshotListCalls()) > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected clean nil exit on parent cancel, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconciler to exit after parent cancel")
	}
}

func TestReconciler_OverdueDeadlineWakeAndOverDeadlineCollapse(t *testing.T) {
	fixedNow := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	baseRunAt := fixedNow.Add(-time.Hour)

	t.Run("past_deadline_with_future_pool_score_woke_back_to_now", func(t *testing.T) {
		// 情况 A：截止时间已过但池中排期还挂在未来：拉回 redis_now_ms 立即唤醒交 Worker 转 DEAD_LETTER。
		cand := domain.ReconcileCandidate{
			ID:         uuid.New(),
			NextRunAt:  baseRunAt,
			DeadlineAt: fixedNow.Add(-time.Minute),
		}
		store := &fakeReconcileStore{candidates: []domain.ReconcileCandidate{cand}, drainAfter: 1}
		queue := &fakeReconcileQueue{states: map[uuid.UUID]domain.DelayedTaskState{
			cand.ID: {
				TaskID:         cand.ID,
				InDelayedPool:  true,
				ScoreUnixMilli: fixedNow.Add(time.Hour).UnixMilli(),
			},
		}}

		r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
			Interval:  25 * time.Millisecond,
			Grace:     time.Hour,
			BatchSize: 10,
			Clock:     func() time.Time { return fixedNow },
		})

		roundDone := make(chan struct{})
		var once sync.Once
		store.mu.Lock()
		store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
		store.mu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- r.Run(ctx)
		}()
		select {
		case <-roundDone:
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatal("timed out waiting for overdue-deadline round")
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("expected clean nil exit, got %v", err)
		}

		restored := queue.restoredIDs()
		if len(restored) != 1 || restored[0] != cand.ID {
			t.Fatalf("expected overdue-deadline candidate sent to repair, got %v", restored)
		}
		if aligns := store.snapshotAlignCalls(); len(aligns) != 0 {
			t.Fatalf("expected no alignment for past deadline, got %+v", aligns)
		}
	})

	t.Run("future_deadline_with_score_beyond_it_collapses_to_deadline", func(t *testing.T) {
		// 情况 B 越界：池中排期越过未来的 DeadlineAt：分数收拢到 ceil_ms(DeadlineAt)，
		// 同时把 PG NextRunAt 对齐到 DeadlineAt 防止到期前每轮空扫。
		cand := domain.ReconcileCandidate{
			ID:         uuid.New(),
			NextRunAt:  baseRunAt,
			DeadlineAt: fixedNow.Add(30 * time.Minute),
		}
		store := &fakeReconcileStore{candidates: []domain.ReconcileCandidate{cand}, drainAfter: 1}
		queue := &fakeReconcileQueue{states: map[uuid.UUID]domain.DelayedTaskState{
			cand.ID: {
				TaskID:         cand.ID,
				InDelayedPool:  true,
				ScoreUnixMilli: cand.DeadlineAt.Add(time.Hour).UnixMilli(),
			},
		}}

		r := newTestReconciler(t, store, queue, scheduler.ReconcilerConfig{
			Interval:  25 * time.Millisecond,
			Grace:     time.Hour,
			BatchSize: 10,
			Clock:     func() time.Time { return fixedNow },
		})

		roundDone := make(chan struct{})
		var once sync.Once
		store.mu.Lock()
		store.onEmptyPage = func() { once.Do(func() { close(roundDone) }) }
		store.mu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- r.Run(ctx)
		}()
		select {
		case <-roundDone:
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatal("timed out waiting for over-deadline collapse round")
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("expected clean nil exit, got %v", err)
		}

		restored := queue.restoredIDs()
		if len(restored) != 1 || restored[0] != cand.ID {
			t.Fatalf("expected over-deadline candidate sent to repair, got %v", restored)
		}
		aligns := store.snapshotAlignCalls()
		if len(aligns) != 1 || len(aligns[0].items) != 1 {
			t.Fatalf("expected 1 alignment moving next_run_at to deadline, got %+v", aligns)
		}
		item := aligns[0].items[0]
		if item.ID != cand.ID || !item.ExpectedNextRunAt.Equal(cand.NextRunAt) || !item.NewNextRunAt.Equal(cand.DeadlineAt) {
			t.Fatalf("unexpected collapse alignment payload: %+v", item)
		}
	})
}
