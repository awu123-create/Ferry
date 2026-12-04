package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// MinTaskMaxAttempts 与 MaxTaskMaxAttempts 定义 Task.MaxAttempts 的合法闭区间（与数据库 CHECK 约束一致）。
	MinTaskMaxAttempts = 1
	MaxTaskMaxAttempts = 20
	// DefaultTaskListLimit 与 MaxTaskListLimit 定义控制面任务列表查询的默认条数与单次合法上限。
	DefaultTaskListLimit = 50
	MaxTaskListLimit     = 200
	// MaxDeadLetterReplayBatch 定义死信批量 Replay 的单次事务最大处理条数。
	MaxDeadLetterReplayBatch = 500
	// maxFutureDeliveryWindow 限制创建 Task 时最多只能预约未来 30 天内（含 30 天整），防止误传很远的未来时间长期占着延迟池。
	maxFutureDeliveryWindow = 30 * 24 * time.Hour
	// EarlyArrivalClockSkewTolerance 给立即任务留出 1s 的机器时间误差容忍，避免刚创建就因为 Worker 时钟稍慢被当成没到点。
	EarlyArrivalClockSkewTolerance = 1 * time.Second
)

// TaskStatus 表示 Task 持久化生命周期的五种状态。
type TaskStatus string

const (
	TaskStatusPending    TaskStatus = "PENDING"
	TaskStatusRetrying   TaskStatus = "RETRYING"
	TaskStatusSucceeded  TaskStatus = "SUCCEEDED"
	TaskStatusDeadLetter TaskStatus = "DEAD_LETTER"
	TaskStatusCancelled  TaskStatus = "CANCELLED"
)

// ParseTaskStatus 校验并将持久化的状态字符串解析为 TaskStatus。
func ParseTaskStatus(raw string) (TaskStatus, error) {
	switch TaskStatus(raw) {
	case TaskStatusPending,
		TaskStatusRetrying,
		TaskStatusSucceeded,
		TaskStatusDeadLetter,
		TaskStatusCancelled:
		return TaskStatus(raw), nil
	default:
		return "", fmt.Errorf("unknown task status %q", raw)
	}
}

// IsTerminal 判断 Task 是否已进入终态。
func (s TaskStatus) IsTerminal() bool {
	return s == TaskStatusSucceeded || s == TaskStatusDeadLetter || s == TaskStatusCancelled
}

// IsActive 判断 Task 是否仍处于可调度或可取消的非终态。
func (s TaskStatus) IsActive() bool {
	return s == TaskStatusPending || s == TaskStatusRetrying
}

const (
	// DeadLetterReasonDeadlineExceeded 记录因越过 DeadlineAt 截止时间而终止投递的死信原因码。
	DeadLetterReasonDeadlineExceeded = "TTL_EXPIRED"
	// DeadLetterReasonEndpointDisabled 记录因目标 Endpoint 已被禁用而终止投递的死信原因码。
	DeadLetterReasonEndpointDisabled = "ENDPOINT_DISABLED"
	// DeadLetterReasonNonRetryable4xx 记录因遭遇不可重试 4xx 契约错误而转入死信的原因码。
	DeadLetterReasonNonRetryable4xx = "NON_RETRYABLE_4XX"
	// DeadLetterReasonUnexpectedRedirect 记录因下游返回 3xx 重定向（不自动跟随）而转入死信的原因码。
	DeadLetterReasonUnexpectedRedirect = "UNEXPECTED_REDIRECT"
	// DeadLetterReasonMaxAttemptsExhausted 记录因耗尽最大尝试次数而转入死信的原因码。
	DeadLetterReasonMaxAttemptsExhausted = "MAX_ATTEMPTS_EXHAUSTED"
	// DeadLetterReasonUnexpectedHTTPStatus 记录因下游返回非标准状态码而转入死信的原因码。
	DeadLetterReasonUnexpectedHTTPStatus = "UNEXPECTED_HTTP_STATUS"
)

// Task 是表示单次可靠 HTTP POST 投递单元与生命周期的聚合根。
type Task struct {
	ID             uuid.UUID
	EndpointID     uuid.UUID
	IdempotencyKey string
	Payload        []byte
	PayloadSHA256  string
	RequestSHA256  string
	Headers        map[string]string
	Status         TaskStatus
	Attempt        int
	MaxAttempts    int
	NextRunAt      time.Time
	DeadlineAt     time.Time
	LastError      string
	ReplayCount    int
	CreatedAt      time.Time
	UpdatedAt      time.Time
	CompletedAt    *time.Time
}

// CreateTaskResult 表示任务创建结果以及本次提交是否新建了 Task 记录。
type CreateTaskResult struct {
	Task    Task
	Created bool
}

// TaskListFilter 封装控制面查询 Task 列表的校验后过滤条件。
type TaskListFilter struct {
	EndpointID *uuid.UUID
	Status     *TaskStatus
	Limit      int
}

// DeadLetterReplayFilter 封装死信批量 Replay 的筛选条件。
// TaskIDs 非 nil 表示勾选模式（1..500 个无重复 UUID）；nil 表示按条件筛选模式。
type DeadLetterReplayFilter struct {
	TaskIDs    []uuid.UUID
	EndpointID *uuid.UUID
	From       *time.Time
	To         *time.Time
}

// ValidateDeadLetterReplayBatchSize 校验批量死信勾选模式的 ID 条数必须位于 1..MaxDeadLetterReplayBatch。
func ValidateDeadLetterReplayBatchSize(count int) error {
	if count == 0 || count > MaxDeadLetterReplayBatch {
		return NewValidationError("task_ids", fmt.Sprintf("must contain between 1 and %d entries", MaxDeadLetterReplayBatch))
	}
	return nil
}

// Validate 校验批量死信筛选条件的不变量：勾选模式条数必须位于 1..MaxDeadLetterReplayBatch，
// 条件模式的 from 不得晚于 to。入站 HTTP 边界解析后统一调用，仓储层不再重复校验。
func (f DeadLetterReplayFilter) Validate() error {
	if f.TaskIDs != nil {
		if err := ValidateDeadLetterReplayBatchSize(len(f.TaskIDs)); err != nil {
			return err
		}
	}
	if f.From != nil && f.To != nil && f.From.After(*f.To) {
		return NewValidationError("from", "must not be after to")
	}
	return nil
}

// TaskReplayReset 封装 DEAD_LETTER 重放回 PENDING 的生命周期字段统一重置计划，
// 单条重放（Task.Replay）与批量重放（Store.ReplayDeadLetters）共享同一份领域规则。
type TaskReplayReset struct {
	Status      TaskStatus
	Attempt     int
	NextRunAt   time.Time
	DeadlineAt  time.Time
	LastError   string
	CompletedAt *time.Time
	UpdatedAt   time.Time
}

// NewTaskReplayReset 以 now 为基准生成重置计划：状态回 PENDING、尝试清零、
// next_run_at 立即到期、deadline_at 顺延 defaultWindow，并清空 last_error 与 completed_at。
func NewTaskReplayReset(defaultWindow time.Duration, now time.Time) (TaskReplayReset, error) {
	if defaultWindow <= 0 {
		return TaskReplayReset{}, NewValidationError("default_window", "must be > 0")
	}
	ts := now.UTC().Truncate(time.Microsecond)
	return TaskReplayReset{
		Status:     TaskStatusPending,
		Attempt:    0,
		NextRunAt:  ts,
		DeadlineAt: ts.Add(defaultWindow),
		LastError:  "",
		UpdatedAt:  ts,
	}, nil
}

// SkippedDisabledEndpoint 汇总因目标 Endpoint 处于禁用态而在批量 Replay 中被跳过的死信统计。
type SkippedDisabledEndpoint struct {
	EndpointID   uuid.UUID
	Name         string
	SkippedCount int
}

// DeadLetterReplayResult 汇总单次批量死信 Replay 事务的执行结果。
type DeadLetterReplayResult struct {
	TaskIDs                  []uuid.UUID
	Truncated                bool
	SkippedDisabledEndpoints []SkippedDisabledEndpoint
}

// NewTaskParams 封装创建 Task 所需的校验后入参。
type NewTaskParams struct {
	Endpoint       Endpoint
	IdempotencyKey string
	RawPayload     []byte
	Headers        map[string]string
	DeliverAt      *time.Time
	MaxAttempts    int
	DeadlineAt     *time.Time
	DefaultWindow  time.Duration
	Now            time.Time
}

// PreDeliveryDecision 表示 Worker 在发起出站 HTTP 请求前的守卫判定结果。
type PreDeliveryDecision struct {
	ShouldDeliver  bool
	AlreadyFinal   bool
	EarlyArrival   bool
	DeadLetterCode string
}

// OutcomeTransition 封装 Task.RecordOutcome 返回的状态迁移结果、只追加 DeliveryAttempt 记录与熔断反馈信号，
// 供外层在单次数据库事务中原子落盘。
type OutcomeTransition struct {
	NextStatus       TaskStatus
	NextAttempt      int
	NextRunAt        time.Time
	LastError        string
	CompletedAt      *time.Time
	Attempt          DeliveryAttempt
	CircuitSuccess   bool
	CircuitRetryable bool
}

// NewTask 校验任务创建不变量并初始化 PENDING 状态的 Task。
//
// 契约要求：
//  1. 要求 params.Endpoint.Enabled == true（否则返回 ErrEndpointDisabled）。
//  2. 要求去除首尾空白后的 IdempotencyKey 非空（否则返回 NewValidationError("idempotency_key", ...)）。
//  3. 要求 len(RawPayload) > 0 且满足合法 JSON 语法，但严禁重新序列化（原样保留原始字节切片）。
//  4. 自定义 Headers 键名统一规范化为 ASCII 小写，并拒绝大小写归并重名与 host、content-length、
//     transfer-encoding 与 x-ferry-* 系统保留头。
//  5. 若 params.DeliverAt 非空且晚于 params.Now + 30 天（闭区间），
//     返回 NewValidationError("deliver_at", ...)；早于或等于 params.Now 按立即投递处理。
//  5. 要求 MaxAttempts 位于 [1, 20]；NextRunAt 默认取 DeliverAt（或 Now），
//     DeadlineAt 为 nil 时默认取 max(NextRunAt, Now) + DefaultWindow（非 nil 时校验同时晚于 NextRunAt 与 Now）。
//  6. 为 Task.ID 生成 UUIDv7，通过 ComputePayloadSHA256(RawPayload) 计算 PayloadSHA256，
//     通过 ComputeRequestSHA256 计算不含服务端 Now 的入站意图指纹 RequestSHA256，
//     设置 Status = TaskStatusPending、Attempt = 0、ReplayCount = 0。
func NewTask(params NewTaskParams) (Task, error) {
	if !params.Endpoint.Enabled {
		return Task{}, ErrEndpointDisabled
	}

	idempotencyKey := strings.TrimSpace(params.IdempotencyKey)
	if idempotencyKey == "" {
		return Task{}, NewValidationError("idempotency_key", "must not be empty")
	}

	if len(params.RawPayload) == 0 || !jsontext.Value(params.RawPayload).IsValid() {
		return Task{}, NewValidationError("payload", "must be a non-empty valid JSON value")
	}

	if params.MaxAttempts < MinTaskMaxAttempts || params.MaxAttempts > MaxTaskMaxAttempts {
		return Task{}, NewValidationError("max_attempts", fmt.Sprintf("must be between %d and %d", MinTaskMaxAttempts, MaxTaskMaxAttempts))
	}

	headers, err := normalizeTaskHeaders(params.Headers)
	if err != nil {
		return Task{}, err
	}

	// PG TIMESTAMPTZ 只有微秒精度：入参时间统一截断到微秒，消除内存纳秒时间落库往返后的亚微秒漂移。
	now := params.Now.UTC().Truncate(time.Microsecond)
	nextRunAt := now
	var deliverAt *time.Time
	if params.DeliverAt != nil {
		truncated := params.DeliverAt.UTC().Truncate(time.Microsecond)
		deliverAt = &truncated
		if deliverAt.After(now.Add(maxFutureDeliveryWindow)) {
			return Task{}, NewValidationError("deliver_at", "must be within 30 days from now")
		}
		nextRunAt = *deliverAt
	}

	var deadlineAt time.Time
	if params.DeadlineAt != nil {
		deadlineAt = params.DeadlineAt.UTC().Truncate(time.Microsecond)
		if !deadlineAt.After(nextRunAt) || !deadlineAt.After(now) {
			return Task{}, NewValidationError("deadline_at", "must be after next_run_at and now")
		}
	} else {
		if params.DefaultWindow <= 0 {
			return Task{}, NewValidationError("default_window", "must be > 0")
		}
		deadlineBase := nextRunAt
		if deadlineBase.Before(now) {
			deadlineBase = now
		}
		deadlineAt = deadlineBase.Add(params.DefaultWindow)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return Task{}, fmt.Errorf("generate task uuid: %w", err)
	}

	payloadSHA256 := ComputePayloadSHA256(params.RawPayload)
	task := Task{
		ID:             id,
		EndpointID:     params.Endpoint.ID,
		IdempotencyKey: idempotencyKey,
		Payload:        bytes.Clone(params.RawPayload),
		PayloadSHA256:  payloadSHA256,
		RequestSHA256:  ComputeRequestSHA256(payloadSHA256, headers, params.MaxAttempts, deliverAt, params.DeadlineAt),
		Headers:        headers,
		Status:         TaskStatusPending,
		Attempt:        0,
		MaxAttempts:    params.MaxAttempts,
		NextRunAt:      nextRunAt,
		DeadlineAt:     deadlineAt,
		ReplayCount:    0,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	return task, nil
}

// VerifyIdempotentReplay 校验重复提交的请求是否与已持久化 Task 的入站意图一致。
//
// 契约要求（见 docs/adr/0004-endpoint-flow-control-and-three-layer-idempotency.md 与 docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md）：
//   - 先校验 EndpointID 与 IdempotencyKey 匹配；
//   - 再比对 RequestSHA256 入站意图指纹：指纹覆盖原始载荷、小写规范化 Headers、max_attempts、
//     deliver_at 与 deadline_at，且完全不含服务端 Now——原样重试（即使隔数秒）幂等返回 nil，
//     混用立即与定时任务或修改任一入参则返回 ErrIdempotencyConflict（调用方返回 409 Conflict）。
func (t Task) VerifyIdempotentReplay(candidate Task) error {
	if t.EndpointID != candidate.EndpointID || t.IdempotencyKey != strings.TrimSpace(candidate.IdempotencyKey) {
		return NewValidationError("idempotency_key", "does not match existing task")
	}
	if t.RequestSHA256 == "" || t.RequestSHA256 != candidate.RequestSHA256 {
		return ErrIdempotencyConflict
	}
	return nil
}

// EvaluatePreDelivery 在 Worker 真正发起 HTTP 请求前，检查当前 Task 能不能投递。
//
// 判定顺序（见 docs/adr/0007-tactical-ddd-and-deep-module-seams.md 与 docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md）：
//   - 已经处于终态（成功/死信/取消）：返回 AlreadyFinal = true，直接跳过。
//   - 还没到执行时间：预约任务和重试任务严格要求 now >= NextRunAt；立即任务允许最多 1s 的机器时间误差，
//     不满足时返回 EarlyArrival = true，交回延迟池等待。
//   - 目标 Endpoint 已禁用：返回 DeadLetterCode = DeadLetterReasonEndpointDisabled。
//   - 已超过 DeadlineAt：返回 DeadLetterCode = DeadLetterReasonDeadlineExceeded。
//   - 其余情况返回 ShouldDeliver = true，放行投递。
func (t Task) EvaluatePreDelivery(ep Endpoint, now time.Time) (PreDeliveryDecision, error) {
	ts := now.UTC().Truncate(time.Microsecond)

	switch {
	case t.Status.IsTerminal():
		return PreDeliveryDecision{AlreadyFinal: true}, nil
	case t.isEarlyArrival(ts):
		return PreDeliveryDecision{EarlyArrival: true}, nil
	case !ep.Enabled:
		return PreDeliveryDecision{DeadLetterCode: DeadLetterReasonEndpointDisabled}, nil
	case !ts.Before(t.DeadlineAt):
		return PreDeliveryDecision{DeadLetterCode: DeadLetterReasonDeadlineExceeded}, nil
	default:
		return PreDeliveryDecision{ShouldDeliver: true}, nil
	}
}

func (t Task) isEarlyArrival(now time.Time) bool {
	if t.isScheduledOrDeferred() {
		return now.Before(t.NextRunAt)
	}
	return now.Add(EarlyArrivalClockSkewTolerance).Before(t.NextRunAt)
}

// isScheduledOrDeferred 判定 Task 是否属于预约、退避重试或已被对账向后对齐的严格排期范畴：
// 这类任务必须等到 now >= NextRunAt 才放行。重放后首轮待立即投递的任务
// （ReplayCount > 0 且 Attempt == 0 且 NextRunAt 未晚于 UpdatedAt）不在此列，
// 与新建立即任务一样享受 EarlyArrivalClockSkewTolerance 跨机时钟误差容忍度。
func (t Task) isScheduledOrDeferred() bool {
	if t.Attempt > 0 || t.Status == TaskStatusRetrying {
		return true
	}
	return t.NextRunAt.After(t.UpdatedAt)
}

// RecordOutcome 对出站 DeliveryResult 进行分级，演进 Task 状态并生成只追加 DeliveryAttempt 记录，
// 再按 backoff 策略计算 RETRYING 档位的 NextRunAt。
//
// 契约要求（见 docs/adr/0005-state-machine-dlq-replay-and-observability-boundary.md、docs/adr/0007-tactical-ddd-and-deep-module-seams.md 与 docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md）：
//   - 要求 t.Status.IsActive()（否则返回 ErrValidation）且 backoff.Validate() 通过。
//   - 递增 Attempt（attemptNo = t.Attempt + 1）并构造包含 TaskID、ReplayCount、AttemptNo 等字段的 DeliveryAttempt。
//   - HTTP 2xx：迁移至 SUCCEEDED；即使请求在 DeadlineAt 前发出、返回时已越过 DeadlineAt，仍按实际结果记 SUCCEEDED。
//   - 3xx 重定向、不可重试 4xx 与非标准状态码（HTTP_UNEXPECTED）：直接迁移至 DEAD_LETTER，不触发熔断可重试计数。
//   - 可重试故障（超时、网络、408、429、5xx）：设置 CircuitRetryable = true 并按以下优先级结算：
//     1. Attempt >= MaxAttempts：记 MAX_ATTEMPTS_EXHAUSTED（优先于 Deadline 检查）；
//     2. 当前已越过 DeadlineAt：记 TTL_EXPIRED；
//     3. 算出的 NextRunAt 达到或超过 DeadlineAt：硬截断记 TTL_EXPIRED，不向前压缩时间挤重试；
//     其余迁移至 RETRYING 并写入退避后的 NextRunAt。
func (t *Task) RecordOutcome(result DeliveryResult, backoff BackoffPolicy, now time.Time) (OutcomeTransition, error) {
	if !t.Status.IsActive() {
		return OutcomeTransition{}, NewValidationError("status", "task must be in an active state (PENDING or RETRYING) to record outcome")
	}
	if err := backoff.Validate(); err != nil {
		return OutcomeTransition{}, err
	}

	ts := now.UTC().Truncate(time.Microsecond)
	t.Attempt++

	transition := OutcomeTransition{
		NextAttempt: t.Attempt,
		NextRunAt:   t.NextRunAt,
		Attempt: DeliveryAttempt{
			TaskID:          t.ID,
			ReplayCount:     t.ReplayCount,
			AttemptNo:       t.Attempt,
			HTTPStatus:      result.HTTPStatus,
			DurationMs:      result.DurationMs,
			ErrorKind:       result.ErrorKind,
			ErrorMessage:    result.ErrorMessage,
			ResponseSnippet: result.ResponseSnippet,
			CreatedAt:       ts,
		},
	}

	switch result.ErrorKind {
	case AttemptErrorNone:
		transition.NextStatus = TaskStatusSucceeded
		transition.LastError = ""
		transition.CompletedAt = &ts
		transition.CircuitSuccess = true
	case AttemptErrorHTTP3xx:
		transition.NextStatus = TaskStatusDeadLetter
		transition.LastError = DeadLetterReasonUnexpectedRedirect
		transition.CompletedAt = &ts
	case AttemptErrorHTTP4xx:
		transition.NextStatus = TaskStatusDeadLetter
		transition.LastError = DeadLetterReasonNonRetryable4xx
		transition.CompletedAt = &ts
	case AttemptErrorHTTPUnexpected:
		transition.NextStatus = TaskStatusDeadLetter
		transition.LastError = DeadLetterReasonUnexpectedHTTPStatus
		transition.CompletedAt = &ts
	default:
		transition.CircuitRetryable = true
		switch {
		case t.Attempt >= t.MaxAttempts:
			transition.NextStatus = TaskStatusDeadLetter
			transition.LastError = DeadLetterReasonMaxAttemptsExhausted
			transition.CompletedAt = &ts
		case !ts.Before(t.DeadlineAt):
			transition.NextStatus = TaskStatusDeadLetter
			transition.LastError = DeadLetterReasonDeadlineExceeded
			transition.CompletedAt = &ts
		default:
			delay := computeRetryDelay(result, t.Attempt, backoff, rand.Float64())
			nextRunAt := ts.Add(delay)
			if !nextRunAt.Before(t.DeadlineAt) {
				// 算出的重试点已达到或超过 Deadline：硬截断直接进死信，不覆盖 NextRunAt 也不向前压缩时间挤重试。
				transition.NextStatus = TaskStatusDeadLetter
				transition.LastError = DeadLetterReasonDeadlineExceeded
				transition.CompletedAt = &ts
			} else {
				transition.NextStatus = TaskStatusRetrying
				transition.NextRunAt = nextRunAt
				transition.LastError = result.ErrorMessage
			}
		}
	}

	t.Status = transition.NextStatus
	t.NextRunAt = transition.NextRunAt
	t.LastError = transition.LastError
	t.UpdatedAt = ts
	t.CompletedAt = transition.CompletedAt

	return transition, nil
}

// Cancel 将处于非终态（PENDING 或 RETRYING）的 Task 迁移为 CANCELLED。
//
// 契约要求（见 docs/adr/0007-tactical-ddd-and-deep-module-seams.md 与 docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md）：
//   - 若 t.Status.IsTerminal()：返回 ErrTaskNotCancellable。
//   - 设置 Status = TaskStatusCancelled、CompletedAt = &now、UpdatedAt = now.UTC()。
func (t *Task) Cancel(now time.Time) error {
	if t.Status.IsTerminal() {
		return ErrTaskNotCancellable
	}

	ts := now.UTC().Truncate(time.Microsecond)
	t.Status = TaskStatusCancelled
	t.CompletedAt = &ts
	t.UpdatedAt = ts
	return nil
}

// Replay 将处于 DEAD_LETTER 终态且目标 Endpoint 已启用的 Task 重置回 PENDING 待投递状态：
// 清零尝试计数、写入新的 Deadline 窗口并在同事务由调用方登记 Outbox 调度意图。
// MaxAttempts、Payload、Headers 与 CreatedAt 保持不变。
func (t *Task) Replay(ep Endpoint, defaultWindow time.Duration, now time.Time) error {
	if t.Status != TaskStatusDeadLetter {
		return ErrTaskNotReplayable
	}
	if !ep.Enabled {
		return ErrEndpointDisabled
	}
	reset, err := NewTaskReplayReset(defaultWindow, now)
	if err != nil {
		return err
	}
	t.Status = reset.Status
	t.Attempt = reset.Attempt
	t.ReplayCount++
	t.NextRunAt = reset.NextRunAt
	t.DeadlineAt = reset.DeadlineAt
	t.LastError = reset.LastError
	t.CompletedAt = reset.CompletedAt
	t.UpdatedAt = reset.UpdatedAt
	return nil
}

// ComputePayloadSHA256 计算原始载荷字节切片的小写十六进制 SHA-256 摘要。
func ComputePayloadSHA256(rawPayload []byte) string {
	sum := sha256.Sum256(rawPayload)
	return hex.EncodeToString(sum[:])
}

// ComputeRequestSHA256 基于已计算的载荷摘要 payloadSHA256 生成不可变入站意图的小写十六进制 SHA-256 指纹：
// 避免在 NewTask 热路径对大载荷重复跑第二遍全文 SHA-256；各段（载荷摘要、按键名字典序升序的小写规范化 Headers、
// max_attempts、deliver_at 与 deadline_at）以 uint64 长度前缀写入（消除分隔符歧义），nil 时间写单字节 0、显式时间写 1 + 微秒时间戳。
// 指纹完全不含服务端 Now，因此网络超时后隔数秒原样重试仍产生相同指纹，幂等返回 200 OK；
// 而修改 payload、headers、max_attempts、deliver_at、deadline_at 任意一项均改变指纹。
func ComputeRequestSHA256(payloadSHA256 string, canonicalHeaders map[string]string, maxAttempts int, deliverAt, deadlineAt *time.Time) string {
	digest := sha256.New()
	var lenBuf [8]byte
	writeLenPrefixed := func(s string) {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(s)))
		_, _ = digest.Write(lenBuf[:])
		_, _ = digest.Write([]byte(s))
	}

	writeLenPrefixed(payloadSHA256)

	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(canonicalHeaders)))
	_, _ = digest.Write(lenBuf[:])
	for _, name := range slices.Sorted(maps.Keys(canonicalHeaders)) {
		writeLenPrefixed(name)
		writeLenPrefixed(canonicalHeaders[name])
	}

	binary.BigEndian.PutUint64(lenBuf[:], uint64(maxAttempts))
	_, _ = digest.Write(lenBuf[:])

	writeOptionalTime := func(ts *time.Time) {
		if ts == nil {
			_, _ = digest.Write([]byte{0})
			return
		}
		_, _ = digest.Write([]byte{1})
		binary.BigEndian.PutUint64(lenBuf[:], uint64(ts.UTC().Truncate(time.Microsecond).UnixMicro()))
		_, _ = digest.Write(lenBuf[:])
	}
	writeOptionalTime(deliverAt)
	writeOptionalTime(deadlineAt)

	return hex.EncodeToString(digest.Sum(nil))
}

// normalizeTaskHeaders 校验自定义请求头后统一转成 ASCII 小写键名：
// 大小写归并后重名（如同时传入 "X-Trace" 与 "x-trace"）返回校验错误；
// host、content-length、transfer-encoding 与 x-ferry-* 系统保留头直接拒绝。
func normalizeTaskHeaders(headers map[string]string) (map[string]string, error) {
	normalized := make(map[string]string, len(headers))
	for name, val := range headers {
		if !isValidHeaderName(name) {
			return nil, NewValidationError("headers", fmt.Sprintf("invalid header name %q", name))
		}
		if !isValidHeaderValue(val) {
			return nil, NewValidationError("headers", fmt.Sprintf("invalid header value for %q", name))
		}
		canonical := strings.ToLower(name)
		if _, dup := normalized[canonical]; dup {
			return nil, NewValidationError("headers", fmt.Sprintf("duplicate header name %q", canonical))
		}
		if canonical == "host" || canonical == "content-length" || canonical == "transfer-encoding" || strings.HasPrefix(canonical, "x-ferry-") {
			return nil, NewValidationError("headers", fmt.Sprintf("reserved header %q is not allowed", canonical))
		}
		normalized[canonical] = val
	}
	return normalized, nil
}

// isValidHeaderName 按 RFC 7230 field-name (tchar) 规范校验 HTTP Header 名称。
func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}

// isValidHeaderValue 拒绝含 CR/LF/NUL 等非法控制字符的 HTTP Header 值，防止请求头注入。
func isValidHeaderValue(val string) bool {
	for i := range len(val) {
		c := val[i]
		if c == '\r' || c == '\n' || c == 0 || (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}
