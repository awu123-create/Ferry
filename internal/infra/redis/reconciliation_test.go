package redis_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/redis"
)

func TestReconciliation_InspectDelayedTasksClassifiesPoolLeaseAndLock(t *testing.T) {
	client := openCleanDelayedRedis(t)
	ctx := context.Background()
	now := redisNow(t, client)

	// 空入参直接返回，不触发任何 Redis 命令。
	if states, err := client.InspectDelayedTasks(ctx, nil); err != nil || states != nil {
		t.Fatalf("expected (nil, nil) for empty input, got (%v, %v)", states, err)
	}
	if _, err := client.InspectDelayedTasks(ctx, []uuid.UUID{uuid.Nil}); err == nil {
		t.Fatal("expected error for nil task id")
	}

	missingID := uuid.New()
	scheduledID := uuid.New()
	leasedID := uuid.New()
	staleLeaseID := uuid.New()
	lockedID := uuid.New()
	orphanLeaseID := uuid.New()

	scheduleMs := now.Add(30 * time.Second).Truncate(time.Millisecond).UnixMilli()
	if err := redis.RawClient(client).ZAdd(ctx, "ferry:delayed", goredis.Z{
		Score:  float64(scheduleMs),
		Member: scheduledID.String(),
	}, goredis.Z{
		Score:  float64(scheduleMs),
		Member: leasedID.String(),
	}, goredis.Z{
		Score:  float64(scheduleMs),
		Member: staleLeaseID.String(),
	}, goredis.Z{
		Score:  float64(scheduleMs),
		Member: lockedID.String(),
	}).Err(); err != nil {
		t.Fatalf("seed ferry:delayed failed: %v", err)
	}
	// leasedID 的租约登记与池中分数同毫秒，模拟 Forwarder 转发途中的活跃 Schedule Lease。
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", leasedID.String(), scheduleMs).Err(); err != nil {
		t.Fatalf("seed active lease failed: %v", err)
	}
	// 分数已变迁后残留的旧租约：分数不相等即视为非活跃租约。
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", staleLeaseID.String(), scheduleMs-1000).Err(); err != nil {
		t.Fatalf("seed stale lease failed: %v", err)
	}
	// 不在池中的任务即使残留租约登记也不得误判活跃。
	orphanLeaseMs := scheduleMs + 15000
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", orphanLeaseID.String(), orphanLeaseMs).Err(); err != nil {
		t.Fatalf("seed orphan lease failed: %v", err)
	}
	lockToken, acquired, err := client.AcquireExecutionLock(ctx, lockedID, 5*time.Second)
	if err != nil || !acquired {
		t.Fatalf("AcquireExecutionLock failed: acquired=%v err=%v", acquired, err)
	}
	t.Cleanup(func() {
		_ = client.ReleaseExecutionLock(context.Background(), lockedID, lockToken)
	})

	states, err := client.InspectDelayedTasks(ctx, []uuid.UUID{
		missingID, scheduledID, leasedID, staleLeaseID, lockedID, orphanLeaseID,
	})
	if err != nil {
		t.Fatalf("InspectDelayedTasks failed: %v", err)
	}
	if len(states) != 6 {
		t.Fatalf("expected 6 states, got %d", len(states))
	}

	want := []domain.DelayedTaskState{
		{TaskID: missingID},
		{TaskID: scheduledID, InDelayedPool: true, ScoreUnixMilli: scheduleMs},
		{TaskID: leasedID, InDelayedPool: true, ScoreUnixMilli: scheduleMs, ScheduleLeaseActive: true},
		{TaskID: staleLeaseID, InDelayedPool: true, ScoreUnixMilli: scheduleMs},
		{TaskID: lockedID, InDelayedPool: true, ScoreUnixMilli: scheduleMs, ExecutionLocked: true},
		{TaskID: orphanLeaseID},
	}
	for i, wantState := range want {
		if states[i] != wantState {
			t.Fatalf("state %d = %+v, want %+v", i, states[i], wantState)
		}
	}
}

func TestReconciliation_RestoreDelayedBatchUsesRedisTimeAndNXSemantics(t *testing.T) {
	client := openCleanDelayedRedis(t)
	ctx := context.Background()

	if restored, err := client.RestoreDelayedBatch(ctx, nil); err != nil || restored != 0 {
		t.Fatalf("expected (0, nil) for empty input, got (%d, %v)", restored, err)
	}
	nilCand := domain.ReconcileCandidate{ID: uuid.Nil, DeadlineAt: time.Now().UTC().Add(time.Hour)}
	if _, err := client.RestoreDelayedBatch(ctx, []domain.ReconcileCandidate{nilCand}); err == nil {
		t.Fatal("expected error for nil task id")
	}

	missingID := uuid.New()
	presentID := uuid.New()
	lockedID := uuid.New()
	cancelledID := uuid.New()
	// 全部候选的 DeadlineAt 落在未来一小时：脚本对已入池的候选只做 NX / 租约拦截语义验证。
	futureDeadline := time.Now().UTC().Add(time.Hour)

	// 池中已有正式排期：NX 不得覆盖，且其匹配的有效租约登记必须原样保留。
	presentScore := redisNow(t, client).Add(30 * time.Second).Truncate(time.Millisecond).UnixMilli()
	if err := redis.RawClient(client).ZAdd(ctx, "ferry:delayed", goredis.Z{
		Score:  float64(presentScore),
		Member: presentID.String(),
	}).Err(); err != nil {
		t.Fatalf("seed present member failed: %v", err)
	}
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", presentID.String(), presentScore).Err(); err != nil {
		t.Fatalf("seed present lease failed: %v", err)
	}

	// 活跃执行锁：任务正在别的节点手上，必须跳过写回。
	lockToken, acquired, err := client.AcquireExecutionLock(ctx, lockedID, 5*time.Second)
	if err != nil || !acquired {
		t.Fatalf("AcquireExecutionLock failed: acquired=%v err=%v", acquired, err)
	}
	t.Cleanup(func() {
		_ = client.ReleaseExecutionLock(context.Background(), lockedID, lockToken)
	})

	// 取消标记：必须拒绝写回并顺手清掉池中与租约表里的残留。
	if err := client.CancelDelayed(ctx, cancelledID, 2*time.Minute); err != nil {
		t.Fatalf("CancelDelayed failed: %v", err)
	}
	cancelledResidue := redisNow(t, client).Add(20 * time.Second).UnixMilli()
	if err := redis.RawClient(client).ZAdd(ctx, "ferry:delayed", goredis.Z{
		Score:  float64(cancelledResidue),
		Member: cancelledID.String(),
	}).Err(); err != nil {
		t.Fatalf("seed cancelled residue failed: %v", err)
	}
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", cancelledID.String(), cancelledResidue).Err(); err != nil {
		t.Fatalf("seed cancelled lease residue failed: %v", err)
	}

	// missingID 预留一条孤儿租约残留：NX 实际新增时才允许清掉。
	orphanLeaseMs := redisNow(t, client).Add(15 * time.Second).UnixMilli()
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", missingID.String(), orphanLeaseMs).Err(); err != nil {
		t.Fatalf("seed orphan lease failed: %v", err)
	}

	beforeMs := redisNow(t, client).UnixMilli()
	restored, err := client.RestoreDelayedBatch(ctx, []domain.ReconcileCandidate{
		{ID: missingID, DeadlineAt: futureDeadline},
		{ID: presentID, DeadlineAt: futureDeadline},
		{ID: lockedID, DeadlineAt: futureDeadline},
		{ID: cancelledID, DeadlineAt: futureDeadline},
	})
	if err != nil {
		t.Fatalf("RestoreDelayedBatch failed: %v", err)
	}
	if restored != 1 {
		t.Fatalf("expected exactly 1 restored task, got %d", restored)
	}

	// 1. 补回分数取自 Redis TIME，且残留孤儿租约记录已被清掉。
	gotScore, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", missingID.String()).Result()
	if err != nil {
		t.Fatalf("expected missingID restored into ferry:delayed, got err=%v", err)
	}
	if delta := int64(gotScore) - beforeMs; delta < 0 || delta > 2000 {
		t.Fatalf("expected restore score from Redis TIME near now, got delta=%dms", delta)
	}
	if _, err := redis.RawClient(client).HGet(ctx, "ferry:delayed:lease", missingID.String()).Result(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("expected orphan lease cleaned after NX restore, got err=%v", err)
	}

	// 2. 池中已有正式排期未被覆盖，且匹配分数的有效租约登记未被误删。
	gotPresent, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", presentID.String()).Result()
	if err != nil || int64(gotPresent) != presentScore {
		t.Fatalf("expected present schedule preserved (%d), got %v err=%v", presentScore, gotPresent, err)
	}
	if _, err := redis.RawClient(client).HGet(ctx, "ferry:delayed:lease", presentID.String()).Result(); err != nil {
		t.Fatalf("expected valid lease record preserved, got err=%v", err)
	}

	// 3. 持锁任务未被写回。
	if _, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", lockedID.String()).Result(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("expected locked task kept out of ferry:delayed, got err=%v", err)
	}

	// 4. 取消任务被拒绝写回且池中/租约表残留被清理。
	if _, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", cancelledID.String()).Result(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("expected cancelled task cleaned from ferry:delayed, got err=%v", err)
	}
	if _, err := redis.RawClient(client).HGet(ctx, "ferry:delayed:lease", cancelledID.String()).Result(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("expected cancelled lease residue cleaned, got err=%v", err)
	}
}

func TestReconciliation_RestoreDelayedBatchCollapsesOverdueAndOverDeadlineSchedules(t *testing.T) {
	client := openCleanDelayedRedis(t)
	ctx := context.Background()
	now := redisNow(t, client)

	// 情况 A：截止时间已过但池中排期还挂在未来 -> 拉回 redis_now_ms 立即唤醒。
	pastDeadlineID := uuid.New()
	pastDeadlineCand := domain.ReconcileCandidate{
		ID:         pastDeadlineID,
		NextRunAt:  now.Add(-time.Hour),
		DeadlineAt: now.Add(-time.Minute),
	}
	pastDeadlineScore := now.Add(time.Hour).Truncate(time.Millisecond).UnixMilli()

	// 情况 B：截止时间未到但池中排期越过了它 -> 收拢到 ceil_ms(DeadlineAt)，绝不提前拉到 now。
	futureDeadlineID := uuid.New()
	futureDeadlineCand := domain.ReconcileCandidate{
		ID:         futureDeadlineID,
		NextRunAt:  now.Add(-time.Hour),
		DeadlineAt: now.Add(30 * time.Minute),
	}
	futureDeadlineMs := domain.CeilUnixMilli(futureDeadlineCand.DeadlineAt)
	futureOverrunScore := futureDeadlineCand.DeadlineAt.Add(time.Hour).Truncate(time.Millisecond).UnixMilli()

	// 活跃转发租约与池中分数同毫秒：任务正在 Forwarder 手上，收拢必须跳过。
	leasedID := uuid.New()
	leasedCand := domain.ReconcileCandidate{
		ID:         leasedID,
		NextRunAt:  now.Add(-time.Hour),
		DeadlineAt: now.Add(-time.Minute),
	}
	leasedScore := now.Add(time.Hour).Truncate(time.Millisecond).UnixMilli()

	// 已等于收拢目标的分数不重复改写，不计入修复条数。
	alignedID := uuid.New()
	alignedCand := domain.ReconcileCandidate{
		ID:         alignedID,
		NextRunAt:  now.Add(-time.Hour),
		DeadlineAt: futureDeadlineCand.DeadlineAt,
	}
	alignedScore := futureDeadlineMs

	if err := redis.RawClient(client).ZAdd(ctx, "ferry:delayed", goredis.Z{
		Score:  float64(pastDeadlineScore),
		Member: pastDeadlineID.String(),
	}, goredis.Z{
		Score:  float64(futureOverrunScore),
		Member: futureDeadlineID.String(),
	}, goredis.Z{
		Score:  float64(leasedScore),
		Member: leasedID.String(),
	}, goredis.Z{
		Score:  float64(alignedScore),
		Member: alignedID.String(),
	}).Err(); err != nil {
		t.Fatalf("seed ferry:delayed failed: %v", err)
	}
	if err := redis.RawClient(client).HSet(ctx, "ferry:delayed:lease", leasedID.String(), leasedScore).Err(); err != nil {
		t.Fatalf("seed active lease failed: %v", err)
	}

	beforeMs := redisNow(t, client).UnixMilli()
	restored, err := client.RestoreDelayedBatch(ctx, []domain.ReconcileCandidate{
		pastDeadlineCand, futureDeadlineCand, leasedCand, alignedCand,
	})
	if err != nil {
		t.Fatalf("RestoreDelayedBatch failed: %v", err)
	}
	if restored != 2 {
		t.Fatalf("expected exactly 2 repaired tasks (overdue wake + over-deadline collapse), got %d", restored)
	}

	gotPast, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", pastDeadlineID.String()).Result()
	if err != nil {
		t.Fatalf("expected overdue task still in pool, got err=%v", err)
	}
	if delta := int64(gotPast) - beforeMs; delta < 0 || delta > 2000 {
		t.Fatalf("expected overdue schedule pulled back to redis now, got delta=%dms", delta)
	}

	gotFuture, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", futureDeadlineID.String()).Result()
	if err != nil || int64(gotFuture) != futureDeadlineMs {
		t.Fatalf("expected over-deadline schedule collapsed to ceil_ms(deadline)=%d, got %v err=%v", futureDeadlineMs, gotFuture, err)
	}

	gotLeased, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", leasedID.String()).Result()
	if err != nil || int64(gotLeased) != leasedScore {
		t.Fatalf("expected leased schedule preserved (%d), got %v err=%v", leasedScore, gotLeased, err)
	}

	gotAligned, err := redis.RawClient(client).ZScore(ctx, "ferry:delayed", alignedID.String()).Result()
	if err != nil || int64(gotAligned) != alignedScore {
		t.Fatalf("expected already-collapsed schedule untouched (%d), got %v err=%v", alignedScore, gotAligned, err)
	}
}
