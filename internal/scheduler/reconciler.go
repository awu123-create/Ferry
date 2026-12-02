package scheduler

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/domain"
)

const (
	defaultReconcileInterval    = 60 * time.Second
	defaultReconcileGrace       = 60 * time.Second
	defaultReconcileBatchSize   = 500
	maxReconcileBatchSize       = 1000
	defaultReconcilePageTimeout = 5 * time.Second
)

// ReconcilerConfig 配置后台对账循环的周期、宽限期、单页数量、单页超时与失败退避上限。
type ReconcilerConfig struct {
	Interval        time.Duration
	Grace           time.Duration
	BatchSize       int
	PageTimeout     time.Duration
	ErrorBackoffCap time.Duration
	Clock           func() time.Time
}

// Reconciler 周期性以 PG 在途任务账本为唯一真相核验 Redis 延迟池：
// 池中排期晚于 PG NextRunAt 时向后对齐持久化排期防止头部饿死；
// 已遗失且无活跃 Execution Lock 的任务按 Redis 当前时间 ZADD NX 补回延迟池交由 Forwarder 转发
// （见 docs/adr/0003-redis-zset-lease-and-pg-reconciler.md 与
// docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md）。
type Reconciler struct {
	log   *zap.Logger
	store ReconcileStore
	queue ReconcileQueue
	cfg   ReconcilerConfig
}

// NewReconciler 校验必需依赖并构造 Reconciler 实例。
func NewReconciler(
	log *zap.Logger,
	store ReconcileStore,
	queue ReconcileQueue,
	cfg ReconcilerConfig,
) (*Reconciler, error) {
	if store == nil {
		return nil, fmt.Errorf("reconciler requires a ReconcileStore")
	}
	if queue == nil {
		return nil, fmt.Errorf("reconciler requires a ReconcileQueue")
	}
	if cfg.BatchSize > maxReconcileBatchSize {
		return nil, fmt.Errorf("reconciler batch size must be <= %d", maxReconcileBatchSize)
	}
	if log == nil {
		log = zap.NewNop()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = defaultReconcileInterval
	}
	if cfg.Grace <= 0 {
		cfg.Grace = defaultReconcileGrace
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultReconcileBatchSize
	}
	if cfg.PageTimeout <= 0 {
		cfg.PageTimeout = defaultReconcilePageTimeout
	}
	if cfg.ErrorBackoffCap <= 0 {
		cfg.ErrorBackoffCap = defaultSchedulerErrorBackoff
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &Reconciler{
		log:   log,
		store: store,
		queue: queue,
		cfg:   cfg,
	}, nil
}

// Run 驱动对账循环直到 ctx 取消。启动时先随机错峰一小段（上限受 Interval 约束），避免多实例同刻齐扫。
func (r *Reconciler) Run(ctx context.Context) error {
	stagger := min(r.cfg.Interval/5, 5*time.Second)
	if !waitRandomDuration(ctx, stagger) {
		return nil
	}

	var backoff time.Duration
	for r.runCycle(ctx, &backoff) {
	}
	return nil
}

// runCycle 执行一整轮对账并等待到下一轮起点：返回 false 表示父 ctx 已取消，应退出循环。
func (r *Reconciler) runCycle(ctx context.Context, backoff *time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}

	restored, aligned, err := r.reconcileRound(ctx)
	switch {
	case err != nil && ctx.Err() == nil:
		*backoff = nextErrorBackoff(*backoff, min(r.cfg.Interval, time.Second), r.cfg.ErrorBackoffCap)
		wait := applyBackoffJitter(*backoff, r.cfg.ErrorBackoffCap)
		r.log.Warn(
			"scheduler batch failed; backing off",
			zap.String("component", "reconciler"),
			zap.Duration("backoff", wait),
			zap.Error(err),
		)
		return waitWakeOrInterval(ctx, nil, wait)
	case err != nil:
		// 对账中途父 ctx 被取消：按整体取消处理，干净退出。
		return false
	}

	*backoff = 0
	if restored > 0 || aligned > 0 {
		r.log.Info(
			"reconciliation round repaired overdue in-flight tasks",
			zap.String("component", "reconciler"),
			zap.Int("restored", restored),
			zap.Int("aligned", aligned),
		)
	}

	sleep := r.cfg.Interval + time.Duration(rand.Int64N(max(int64(r.cfg.Interval/10), 1)))
	return waitWakeOrInterval(ctx, nil, sleep)
}

// reconcileRound 以进入循环时刻固定一个 cutoff，按 (next_run_at, id) 游标翻页排空全部超期在途任务。
// 返回本轮实际补回延迟池与向后对齐持久化排期的条数。
func (r *Reconciler) reconcileRound(ctx context.Context) (int, int, error) {
	cutoff := r.now().Add(-r.cfg.Grace)

	var totalRestored, totalAligned int
	var cursor *domain.ReconcileCursor
	for {
		if ctx.Err() != nil {
			return totalRestored, totalAligned, ctx.Err()
		}

		pageCtx, cancelPage := context.WithTimeout(ctx, r.cfg.PageTimeout)
		restored, aligned, last, hasMore, err := r.reconcilePage(pageCtx, cutoff, cursor)
		if err != nil {
			cancelPage()
			return totalRestored, totalAligned, err
		}
		totalRestored += restored
		totalAligned += aligned
		cancelPage()

		if !hasMore {
			return totalRestored, totalAligned, nil
		}
		// 翻页键取本页最后一条“原始”候选行：已被对齐改写的行不会在本轮再次入扫，
		// 游标单调递增保证整轮无重复无遗漏。
		cursor = &domain.ReconcileCursor{NextRunAt: last.NextRunAt, ID: last.ID}
	}
}

func (r *Reconciler) reconcilePage(
	ctx context.Context,
	cutoff time.Time,
	cursor *domain.ReconcileCursor,
) (restored, aligned int, last domain.ReconcileCandidate, hasMore bool, err error) {
	candidates, err := r.store.ListReconcileCandidates(ctx, cutoff, cursor, r.cfg.BatchSize)
	if err != nil {
		return 0, 0, last, false, fmt.Errorf("list reconcile candidates: %w", err)
	}
	if len(candidates) == 0 {
		return 0, 0, last, false, nil
	}
	last = candidates[len(candidates)-1]

	taskIDs := make([]uuid.UUID, len(candidates))
	for i, cand := range candidates {
		taskIDs[i] = cand.ID
	}
	states, err := r.queue.InspectDelayedTasks(ctx, taskIDs)
	if err != nil {
		return 0, 0, last, false, fmt.Errorf("inspect delayed tasks: %w", err)
	}
	if err := verifyDelayedTaskStates(taskIDs, states); err != nil {
		return 0, 0, last, false, err
	}

	var alignments []domain.TaskNextRunAlignment
	var missingIDs []uuid.UUID
	for i, cand := range candidates {
		state := states[i]
		if state.InDelayedPool {
			// 池中已排正式时间：仅当排期确实晚于 PG NextRunAt（亚毫秒向上取整后比较）、
			// 无活跃转发租约、无执行锁，且新时间仍在 Deadline 内时才向后对齐。
			if state.ScheduleLeaseActive || state.ExecutionLocked {
				continue
			}
			if state.ScoreUnixMilli <= domain.CeilUnixMilli(cand.NextRunAt) {
				continue
			}
			newRunAt := time.UnixMilli(state.ScoreUnixMilli).UTC()
			if !newRunAt.Before(cand.DeadlineAt) {
				continue
			}
			alignments = append(alignments, domain.TaskNextRunAlignment{
				ID:                cand.ID,
				ExpectedNextRunAt: cand.NextRunAt,
				NewNextRunAt:      newRunAt,
			})
			continue
		}
		// 池中已遗失：仍持有活跃 Execution Lock 的任务正在别的节点手上，留给下一轮。
		if !state.ExecutionLocked {
			missingIDs = append(missingIDs, cand.ID)
		}
	}

	if len(alignments) > 0 {
		n, alignErr := r.store.AlignReconciledNextRunAt(ctx, alignments, r.now())
		if alignErr != nil {
			return 0, 0, last, false, fmt.Errorf("align reconciled next_run_at: %w", alignErr)
		}
		aligned = n
	}
	if len(missingIDs) > 0 {
		n, restoreErr := r.queue.RestoreDelayedBatch(ctx, missingIDs)
		if restoreErr != nil {
			return 0, 0, last, false, fmt.Errorf("restore delayed tasks: %w", restoreErr)
		}
		restored = n
	}

	return restored, aligned, last, len(candidates) >= r.cfg.BatchSize, nil
}

func (r *Reconciler) now() time.Time {
	return r.cfg.Clock().UTC()
}

func verifyDelayedTaskStates(taskIDs []uuid.UUID, states []domain.DelayedTaskState) error {
	if len(states) != len(taskIDs) {
		return fmt.Errorf("inspect delayed tasks: got %d states for %d tasks", len(states), len(taskIDs))
	}
	for i, state := range states {
		if state.TaskID != taskIDs[i] {
			return fmt.Errorf("inspect delayed tasks: state order mismatch at index %d", i)
		}
	}
	return nil
}

func waitRandomDuration(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(time.Duration(rand.Int64N(int64(d))))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
