package httpclient

import (
	"net/http"
	"time"
)

// SanitizeUTF8ForTest 向 package httpclient_test 暴露最小测试切口：响应片段 UTF-8/NUL/字节上限清洗。
func SanitizeUTF8ForTest(b []byte, maxBytes int, truncated bool) string {
	return sanitizeUTF8(b, maxBytes, truncated)
}

// ParseRetryAfterForTest 向 package httpclient_test 暴露最小测试切口：
// headerVal 与 extraVal 组成 Retry-After 头的 1~2 个取值（hasExtra 为 true 即构成多值头），
// elapsedMs 为读响应体耗时（毫秒）；真实链路中耗时恒非负且远小于一天，越界值按 0/24h 夹紧。
func ParseRetryAfterForTest(status int, headerVal, extraVal string, hasExtra bool, elapsedMs int64) *time.Duration {
	values := []string{headerVal}
	if hasExtra {
		values = append(values, extraVal)
	}
	receivedAt := time.Unix(1_700_000_000, 0).UTC()
	elapsed := time.Duration(min(max(elapsedMs, 0), int64(24*time.Hour/time.Millisecond))) * time.Millisecond
	finishedAt := receivedAt.Add(elapsed)
	return parseRetryAfter(status, http.Header{"Retry-After": values}, receivedAt, finishedAt)
}
