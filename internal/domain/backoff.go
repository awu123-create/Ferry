package domain

import (
	"math"
	"time"
)

// domain 不导入 net/http，用包内私有常量对齐 429/503 两个触发 Retry-After 解析的状态码。
const (
	httpStatusTooManyRequests    = 429
	httpStatusServiceUnavailable = 503
)

const (
	// minBackoffBase 与 maxBackoffCap 约束 BackoffPolicy.Base 与 Cap 的合法区间。
	minBackoffBase = time.Millisecond
	maxBackoffCap  = 24 * time.Hour
	// minBackoffMultiplier 与 maxBackoffMultiplier 约束指数放大系数的合法闭区间。
	minBackoffMultiplier = 1.0
	maxBackoffMultiplier = 10.0
	// maxBackoffJitterRatio 约束随机零头占比上限，防止抖动盖过退避本身。
	maxBackoffJitterRatio = 0.5

	// MaxRetryAfter 封顶下游 Retry-After 提示的绝对上限，防止远期头把任务挂起过久；
	// 出站适配器解析 Retry-After 时依赖该导出常量。
	MaxRetryAfter = time.Hour
)

// BackoffPolicy 描述可重试故障后推进 NextRunAt 的指数退避与随机零头参数。
type BackoffPolicy struct {
	Base        time.Duration
	Multiplier  float64
	Cap         time.Duration
	JitterRatio float64
	JitterCap   time.Duration
}

// Validate 校验退避策略不变量；Base 与 Cap 构成链式约束 1ms <= Base <= Cap <= 24h。
func (p BackoffPolicy) Validate() error {
	if p.Base < minBackoffBase || p.Base > p.Cap || p.Cap > maxBackoffCap {
		return NewValidationError("backoff", "base must be >= 1ms, base must be <= cap and cap must be <= 24h")
	}
	if math.IsNaN(p.Multiplier) || math.IsInf(p.Multiplier, 0) || p.Multiplier < minBackoffMultiplier || p.Multiplier > maxBackoffMultiplier {
		return NewValidationError("backoff", "multiplier must be a finite number between 1.0 and 10.0")
	}
	if math.IsNaN(p.JitterRatio) || math.IsInf(p.JitterRatio, 0) || p.JitterRatio < 0 || p.JitterRatio > maxBackoffJitterRatio {
		return NewValidationError("backoff", "jitter_ratio must be a finite number between 0 and 0.5")
	}
	if p.JitterCap < 0 {
		return NewValidationError("backoff", "jitter_cap must be >= 0")
	}
	return nil
}

// computeRetryDelay 计算第 attemptNo 次失败投递后的再调度等待时长（attemptNo 从 1 起计）。
// unitRand 为 [0, 1) 均匀随机数，生产调用方传入 rand.Float64()，测试传入固定值验证精确上下界。
//
// 优先采用下游 429/503 携带的合法 Retry-After 提示（nil 以外的任意值含 0 均生效）：先封顶到 MaxRetryAfter
// 再向上叠加 [0, min(hint*ratio, jitter_cap)) 正向零头且不做二次封顶，避免大量触顶任务被削平到同一毫秒碰撞。
// 其余可重试故障走标准指数退避：先按 Cap 封顶标称值再叠加 [-maxJitter, +maxJitter) 双向均衡零头，
// 防止同批失败任务在同一时刻扎堆重试，同时保证零头不会把档位整体推过下一个标称值太远。
func computeRetryDelay(result DeliveryResult, attemptNo int, policy BackoffPolicy, unitRand float64) time.Duration {
	if (result.HTTPStatus == httpStatusTooManyRequests || result.HTTPStatus == httpStatusServiceUnavailable) && result.RetryAfter != nil {
		hint := min(max(*result.RetryAfter, 0), MaxRetryAfter)
		maxJitter := min(float64(hint)*policy.JitterRatio, float64(policy.JitterCap))
		return hint + time.Duration(unitRand*maxJitter)
	}

	cur := float64(policy.Base)
	for range attemptNo - 1 {
		cur *= policy.Multiplier
		// 在转 time.Duration 前饱和截断，防止超大 attemptNo 溢出 int64 后变负数反向缩短退避。
		if math.IsInf(cur, 0) || cur >= float64(policy.Cap) {
			cur = float64(policy.Cap)
			break
		}
	}
	nominal := min(time.Duration(cur), policy.Cap)
	maxJitter := min(float64(nominal)*policy.JitterRatio, float64(policy.JitterCap))
	return nominal + time.Duration((unitRand*2-1)*maxJitter)
}
