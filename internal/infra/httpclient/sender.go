package httpclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
)

const (
	maxDrainBytes    = 64 << 10
	maxErrorMsgBytes = 512
)

// Sender 使用调优后的连接池发起 HTTP POST 请求，支持原始字节 HMAC 签名与有界响应截断。
type Sender struct {
	client          *http.Client
	maxSnippetBytes int
}

// NewSender 构造带连接池调优参数的出站 HTTP 投递客户端。
func NewSender(maxSnippetBytes int) *Sender {
	if maxSnippetBytes <= 0 {
		maxSnippetBytes = config.DefaultMaxResponseSnippetBytes
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          1000,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &Sender{
		client: &http.Client{
			Transport: transport,
			// Webhook 投递不自动跟随 3xx 重定向，防止 301/302 将 POST 转为无载荷 GET 或绕过目标地址约束。
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		maxSnippetBytes: maxSnippetBytes,
	}
}

// Send 原样使用 req.RawPayload 发起单次出站 HTTP POST 请求并汇总结果。
func (s *Sender) Send(ctx context.Context, req domain.DeliveryRequest) domain.DeliveryResult {
	callCtx := ctx
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	started := time.Now()
	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, req.EndpointURL, bytes.NewReader(req.RawPayload))
	if err != nil {
		return domain.DeliveryResult{
			DurationMs:   int(time.Since(started).Milliseconds()),
			ErrorKind:    domain.AttemptErrorNetwork,
			ErrorMessage: truncateText(fmt.Sprintf("build request: %v", err), maxErrorMsgBytes),
		}
	}

	applyDeliveryHeaders(httpReq, req)

	resp, err := s.client.Do(httpReq)
	durationMs := int(time.Since(started).Milliseconds())
	if err != nil {
		return domain.DeliveryResult{
			DurationMs:   durationMs,
			ErrorKind:    classifyTransportError(err),
			ErrorMessage: truncateText(err.Error(), maxErrorMsgBytes),
		}
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	// 响应片段仅作审计记录：一旦拿到下游 HTTP 状态码，即以状态码判定成败，
	// 读取响应体出错不覆盖下游已返回的 2xx 成功或其他显式状态码分类。
	// receivedAt 锚定响应头到达时刻作为 Retry-After 目标时间的基准，
	// finishedAt 扣减读响应体耗时，避免慢响应体把重试提示提前消化掉。
	receivedAt := time.Now().UTC()
	snippet, _ := readBoundedSnippet(resp.Body, s.maxSnippetBytes)
	finishedAt := time.Now().UTC()

	kind, errMsg := classifyHTTPStatus(resp.StatusCode)
	return domain.DeliveryResult{
		HTTPStatus:      resp.StatusCode,
		DurationMs:      durationMs,
		ErrorKind:       kind,
		ErrorMessage:    errMsg,
		ResponseSnippet: snippet,
		RetryAfter:      parseRetryAfter(resp.StatusCode, resp.Header, receivedAt, finishedAt),
	}
}

func applyDeliveryHeaders(httpReq *http.Request, req domain.DeliveryRequest) {
	// 自定义 Headers 已在 domain.NewTask 完成小写规范化并拒绝保留头；
	// 出站侧不再重复过滤，系统强制头 X-Ferry-* 与缺省 Content-Type 统一在下方覆盖设置。
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	if httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	httpReq.Header.Set("X-Ferry-Task-ID", req.TaskID.String())
	httpReq.Header.Set("X-Ferry-Attempt", strconv.Itoa(req.AttemptNo))

	if req.SigningSecret != "" {
		sentAt := req.SentAt
		if sentAt.IsZero() {
			sentAt = time.Now().UTC()
		}
		ts := sentAt.Unix()
		sig := domain.Endpoint{SigningSecret: req.SigningSecret}.SignPayload(ts, req.RawPayload)
		httpReq.Header.Set("X-Ferry-Timestamp", strconv.FormatInt(ts, 10))
		httpReq.Header.Set("X-Ferry-Signature", sig)
	}
}

func readBoundedSnippet(body io.Reader, limit int) (string, error) {
	raw, err := io.ReadAll(io.LimitReader(body, int64(limit)))
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	if err != nil {
		return string(raw), err
	}
	return string(raw), nil
}

func classifyTransportError(err error) domain.AttemptErrorKind {
	if errors.Is(err, context.DeadlineExceeded) {
		return domain.AttemptErrorTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return domain.AttemptErrorTimeout
	}
	return domain.AttemptErrorNetwork
}

func classifyHTTPStatus(status int) (domain.AttemptErrorKind, string) {
	switch {
	case status >= http.StatusOK && status < http.StatusMultipleChoices:
		return domain.AttemptErrorNone, ""
	case status >= http.StatusMultipleChoices && status < http.StatusBadRequest:
		return domain.AttemptErrorHTTP3xx, fmt.Sprintf("HTTP %d (redirect not followed)", status)
	case status == http.StatusRequestTimeout:
		return domain.AttemptErrorTimeout, http.StatusText(status)
	case status == http.StatusTooManyRequests:
		return domain.AttemptErrorHTTP429, http.StatusText(status)
	case status >= http.StatusBadRequest && status < http.StatusInternalServerError:
		return domain.AttemptErrorHTTP4xx, fmt.Sprintf("HTTP %d", status)
	case status >= http.StatusInternalServerError && status <= 599:
		return domain.AttemptErrorHTTP5xx, fmt.Sprintf("HTTP %d", status)
	default:
		// 小于 200 或大于等于 600 属于非标准状态码，直接判为不可预期的下游异常。
		return domain.AttemptErrorHTTPUnexpected, fmt.Sprintf("HTTP %d (unexpected status)", status)
	}
}

// parseRetryAfter 仅对 429/503 解析单值 Retry-After 头，返回扣除读响应体耗时后的剩余等待时长。
// 多值头视为冲突忽略；整数秒形式限定为合法 int64 范围内的 1*DIGIT 正整数
// （超出 int64 上限按非法头忽略并回退指数退避），在 int64 范围内先与 3600 秒比较封顶
// 再换算 time.Duration 防止乘法溢出；日期形式支持三种标准 HTTP 日期格式。
// 不读取未验证的响应 Date 头，一律以响应头到达时刻封顶目标时间，防止旧缓存 Date 头误导退避计算。
func parseRetryAfter(status int, header http.Header, receivedAt, finishedAt time.Time) time.Duration {
	if status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable {
		return 0
	}
	vals := header.Values("Retry-After")
	if len(vals) != 1 {
		return 0
	}
	raw := strings.TrimSpace(vals[0])
	if raw == "" {
		return 0
	}

	var target time.Time
	if isASCIIDigits(raw) {
		sec, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || sec <= 0 {
			return 0
		}
		// 先与封顶秒数做整数比较再换算，防止超大 int64 直接乘 time.Second 溢出为负数。
		maxSec := int64(domain.MaxRetryAfter / time.Second)
		if sec > maxSec {
			sec = maxSec
		}
		target = receivedAt.Add(time.Duration(sec * int64(time.Second)))
	} else {
		retryAt, err := http.ParseTime(raw)
		if err != nil {
			return 0
		}
		target = retryAt.UTC()
		if capped := receivedAt.Add(domain.MaxRetryAfter); target.After(capped) {
			target = capped
		}
	}

	remaining := target.Sub(finishedAt)
	if remaining <= 0 {
		return 0
	}
	return remaining
}

// isASCIIDigits 判断非空字符串是否全部由 ASCII 数字 0-9 组成（RFC 9110 的 1*DIGIT）。
func isASCIIDigits(raw string) bool {
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return raw != ""
}

func truncateText(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return s[:maxBytes]
}
