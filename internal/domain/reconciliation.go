package domain

import (
	"time"

	"github.com/google/uuid"
)

// ReconcileCursor 标识按 (next_run_at ASC, id ASC) 扫描超期在途 Task 的键集分页游标。
type ReconcileCursor struct {
	NextRunAt time.Time
	ID        uuid.UUID
}

// ReconcileCandidate 表示后台 Reconciliation 扫描出的单条超期在途 Task 轻量投影。
type ReconcileCandidate struct {
	ID         uuid.UUID
	NextRunAt  time.Time
	DeadlineAt time.Time
}

// DelayedTaskState 表示单条 Task 在 Redis 延迟池与协调原语中的探活快照。
type DelayedTaskState struct {
	TaskID              uuid.UUID
	InDelayedPool       bool
	ScoreUnixMilli      int64
	ExecutionLocked     bool
	ScheduleLeaseActive bool
}

// TaskNextRunAlignment 描述需要向后对齐持久化 NextRunAt 的单条乐观条件更新项。
type TaskNextRunAlignment struct {
	ID                uuid.UUID
	ExpectedNextRunAt time.Time
	NewNextRunAt      time.Time
}

// CeilUnixMilli 将时间戳规范化为 UTC 后按毫秒向上取整。
// PostgreSQL TIMESTAMPTZ 为微秒精度，而延迟池以毫秒分数排期；向上取整既防止截断亚毫秒尾数引发早到空转，
// 也为 Reconciliation 比对池中分数与持久化 NextRunAt 提供统一基准。
func CeilUnixMilli(t time.Time) int64 {
	utc := t.UTC()
	ms := utc.UnixMilli()
	if utc.Nanosecond()%int(time.Millisecond) != 0 {
		return ms + 1
	}
	return ms
}
