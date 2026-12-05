package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// AttemptErrorKind 对单次投递尝试（Delivery Attempt）的出站 HTTP 结果进行错误分类。
type AttemptErrorKind string

const (
	AttemptErrorNone    AttemptErrorKind = ""
	AttemptErrorTimeout AttemptErrorKind = "TIMEOUT"
	AttemptErrorNetwork AttemptErrorKind = "NETWORK"
	AttemptErrorHTTP3xx AttemptErrorKind = "HTTP_3XX"
	AttemptErrorHTTP4xx AttemptErrorKind = "HTTP_4XX"
	AttemptErrorHTTP429 AttemptErrorKind = "HTTP_429"
	AttemptErrorHTTP5xx AttemptErrorKind = "HTTP_5XX"
	// AttemptErrorHTTPUnexpected 记录下游返回小于 200 或大于等于 600 的非标准状态码。
	AttemptErrorHTTPUnexpected AttemptErrorKind = "HTTP_UNEXPECTED"
)

// ParseAttemptErrorKind 校验并将原始持久化字符串解析为已知的 AttemptErrorKind。
func ParseAttemptErrorKind(raw string) (AttemptErrorKind, error) {
	switch kind := AttemptErrorKind(raw); kind {
	case AttemptErrorNone,
		AttemptErrorTimeout,
		AttemptErrorNetwork,
		AttemptErrorHTTP3xx,
		AttemptErrorHTTP4xx,
		AttemptErrorHTTP429,
		AttemptErrorHTTP5xx,
		AttemptErrorHTTPUnexpected:
		return kind, nil
	default:
		return "", fmt.Errorf("unknown attempt error kind %q", raw)
	}
}

// DeliveryAttempt 表示一次实际发出 HTTP 请求后生成的不可变、只追加投递尝试记录。
type DeliveryAttempt struct {
	ID              int64
	TaskID          uuid.UUID
	ReplayCount     int
	AttemptNo       int
	HTTPStatus      int
	DurationMs      int
	ErrorKind       AttemptErrorKind
	ErrorMessage    string
	ResponseSnippet string
	CreatedAt       time.Time
}

// DeliveryRequest 承载出站 HTTP 适配器发起单次投递尝试所需的全部数据。
type DeliveryRequest struct {
	TaskID        uuid.UUID
	EndpointURL   string
	SigningSecret string
	AttemptNo     int
	Timeout       time.Duration
	Headers       map[string]string
	RawPayload    []byte
	SentAt        time.Time
}

// DeliveryResult 汇总单次出站 HTTP 投递尝试的返回结果。
type DeliveryResult struct {
	HTTPStatus      int
	DurationMs      int
	ErrorKind       AttemptErrorKind
	ErrorMessage    string
	ResponseSnippet string
	// RetryAfter 仅在 429/503 响应携带符合 RFC 9110 单值语法的 Retry-After 头时携带扣减读响应体耗时后的剩余等待时长；
	// nil 表示无头、状态码不符或格式非法，此时退回标准指数退避；指向 0 表示合法提示已耗尽，应零等待立即重排。
	// 仅在进程内传递，不落库也不进 REST DTO。
	RetryAfter *time.Duration
}

// ReadyDelivery 表示从就绪流拉取到的单条待投递任务句柄；处理完毕后调用 Ack 推进确认水位。
type ReadyDelivery struct {
	TaskID uuid.UUID
	Ack    func()
}

// OutboxItem 表示延迟通道从发件箱取出、待写入延迟池的单条记录。
type OutboxItem struct {
	TaskID    uuid.UUID
	DeliverAt time.Time
}

// DelayedLeaseBatch 打包这一轮从延迟池取出的 Task ID，以及这批任务对应的 Schedule Lease 到期时间（毫秒）。
type DelayedLeaseBatch struct {
	TaskIDs      []uuid.UUID
	LeaseUntilMs int64
}

// ExecutionLockBudget 计算持有有效期为 ttl 的 Execution Lock 时，整条多步 I/O 链路可共享的总超时预算（75% TTL）。
// 对 ttl >= 2ns 严格小于 ttl，为收尾留出至少 25% 安全余量；对非正时长返回 0。
func ExecutionLockBudget(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return 0
	}
	margin := max(ttl/4, time.Nanosecond)
	return max(ttl-margin, time.Nanosecond)
}
