package api

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

// EndpointStore 定义 HTTP 控制面对 Endpoint 所需的持久化操作。
type EndpointStore interface {
	CreateEndpoint(ctx context.Context, ep domain.Endpoint) error
	GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error)
	ListEndpoints(ctx context.Context) ([]domain.Endpoint, error)
	UpdateEndpoint(ctx context.Context, ep domain.Endpoint, expectedUpdatedAt time.Time) error
}

// TaskStore 定义 HTTP 控制面对 Task 所需的持久化操作。
type TaskStore interface {
	CreateTaskIdempotent(ctx context.Context, task domain.Task) (domain.CreateTaskResult, error)
	GetTask(ctx context.Context, id uuid.UUID) (domain.Task, error)
	ListTasks(ctx context.Context, filter domain.TaskListFilter) ([]domain.Task, error)
	ListDeliveryAttempts(ctx context.Context, taskID uuid.UUID) ([]domain.DeliveryAttempt, error)
	CancelTask(ctx context.Context, taskID uuid.UUID, now time.Time) (domain.Task, error)
	ReplayTask(ctx context.Context, taskID uuid.UUID, defaultWindow time.Duration, now time.Time) (domain.Task, error)
	ReplayDeadLetters(ctx context.Context, filter domain.DeadLetterReplayFilter, defaultWindow time.Duration, now time.Time) (domain.DeadLetterReplayResult, error)
}

// ExecutionLocker 提供 Worker 在途投递与 API 取消操作之间的执行互斥保护。
type ExecutionLocker interface {
	AcquireExecutionLock(ctx context.Context, taskID uuid.UUID, ttl time.Duration) (token string, acquired bool, err error)
	ReleaseExecutionLock(ctx context.Context, taskID uuid.UUID, token string) error
}

// DelayedCanceller 在任务取消落盘后清理延迟池记录，并写入带过期时间的取消标记阻止迟到的写回。
type DelayedCanceller interface {
	CancelDelayed(ctx context.Context, taskID uuid.UUID, cancelMarkerTTL time.Duration) error
}

// ReadinessProbe 用于 /readyz 检查下游基础设施组件的连通状态。
type ReadinessProbe interface {
	Ping(ctx context.Context) error
}

// ReadinessCheck 描述 /readyz 的单个具名依赖探针及其是否属于入口硬依赖。
// Critical 为 true 时探针失败将使 /readyz 返回 503；为 false 时探针失败保持 200 并标记 degraded。
type ReadinessCheck struct {
	Name     string
	Probe    ReadinessProbe
	Critical bool
}
