package scheduler

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

// OutboxStore 定义 OutboxRelay 消费的 PostgreSQL 事务发件箱操作接口。
type OutboxStore interface {
	ClaimAndDispatchImmediateOutbox(
		ctx context.Context,
		now time.Time,
		limit int,
		dispatch func(ctx context.Context, taskIDs []uuid.UUID) error,
	) (int, error)
	ClaimAndDispatchDelayedOutbox(
		ctx context.Context,
		now time.Time,
		limit int,
		dispatch func(ctx context.Context, items []domain.OutboxItem) error,
	) (int, error)
	WaitForOutboxNotification(ctx context.Context) error
}

// ReadyPublisher 定义向 Kafka 发布就绪 Task ID 的出站接口。
type ReadyPublisher interface {
	PublishTaskIDs(ctx context.Context, taskIDs []uuid.UUID) error
}

// DelayedEnqueuer 定义 Outbox 延迟通道批量写入延迟池的接口。
type DelayedEnqueuer interface {
	ScheduleDelayedBatch(ctx context.Context, items []domain.OutboxItem) error
}

// DelayedQueue 定义 DelayedForwarder 领取到期任务批次、发完后再按租约确认删除的延迟池接口。
type DelayedQueue interface {
	ClaimDelayed(ctx context.Context, limit int, leaseTTL time.Duration) (domain.DelayedLeaseBatch, error)
	AckDelayed(ctx context.Context, batch domain.DelayedLeaseBatch) error
}

// ReconcileStore 定义后台 Reconciliation 分页扫描超期在途 Task 并向后条件对齐 NextRunAt 的存储接口。
type ReconcileStore interface {
	ListReconcileCandidates(
		ctx context.Context,
		cutoff time.Time,
		cursor *domain.ReconcileCursor,
		limit int,
	) ([]domain.ReconcileCandidate, error)
	AlignReconciledNextRunAt(
		ctx context.Context,
		alignments []domain.TaskNextRunAlignment,
		now time.Time,
	) (int, error)
}

// ReconcileQueue 定义后台 Reconciliation 管道探活延迟池状态与原子修复候选 Task 的缓存接口。
type ReconcileQueue interface {
	InspectDelayedTasks(ctx context.Context, taskIDs []uuid.UUID) ([]domain.DelayedTaskState, error)
	RestoreDelayedBatch(ctx context.Context, candidates []domain.ReconcileCandidate) (int, error)
}
