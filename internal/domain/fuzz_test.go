package domain_test

import (
	"bytes"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

var fuzzTaskEndpoint = domain.Endpoint{ID: uuid.MustParse("018f0000-0000-7000-8000-000000000001"), Enabled: true}

var fuzzTaskNow = time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)

// FuzzNewTaskHeaders 喂入任意 Header 键值对直接调用公开入口 domain.NewTask：
// 凡返回 err == nil，任务 Headers 的键必须已小写规范化、非空、不含空白或控制字符
// （< 0x20 / 0x7f，即 RFC 7230 tchar 词法）且不以 x-ferry- 保留前缀开头；
// 值不含 \r / \n / \x00 等注入控制字符。domain 包 depguard 禁止导入 net/http，
// 故按 RFC token 规则在测试内直接校验，不经标准库 Header 解析。
func FuzzNewTaskHeaders(f *testing.F) {
	f.Add("X-Trace-Id", "abc", "x-order-source", "checkout")
	f.Add("", "", "\x00\r\n", "\x7f\x1f")
	f.Add("X-Ferry-Task-ID", "reserved", "HOST", "evil")
	f.Add("aaaaaaaa", "bbbbbbbb", "A", "B")
	f.Fuzz(func(t *testing.T, keyA, valA, keyB, valB string) {
		headers := map[string]string{keyA: valA}
		if keyA != keyB || valA != valB {
			headers[keyB] = valB
		}

		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       fuzzTaskEndpoint,
			IdempotencyKey: "fuzz-task",
			RawPayload:     []byte(`{"k":1}`),
			Headers:        headers,
			MaxAttempts:    domain.MaxTaskMaxAttempts,
			DefaultWindow:  time.Hour,
			Now:            fuzzTaskNow,
		})
		if err != nil {
			return
		}

		if len(task.Headers) == 0 {
			t.Fatalf("accepted headers produced empty normalized header set: %q", headers)
		}
		for name, val := range task.Headers {
			if name == "" {
				t.Fatalf("normalized header name must be non-empty, got %q", name)
			}
			if name != strings.ToLower(name) {
				t.Fatalf("header name %q must be lowercased", name)
			}
			for i := range len(name) {
				c := name[i]
				if c < 0x20 || c == 0x7f {
					t.Fatalf("header name %q contains control character 0x%02x", name, c)
				}
				if c == ' ' || c == '\t' {
					t.Fatalf("header name %q contains whitespace", name)
				}
			}
			if strings.HasPrefix(name, "x-ferry-") {
				t.Fatalf("reserved header prefix accepted: %q", name)
			}
			for i := range len(val) {
				c := val[i]
				if c == '\r' || c == '\n' || c == 0 {
					t.Fatalf("header value for %q contains forbidden control character 0x%02x", name, c)
				}
			}
		}
	})
}

// fuzzCanonicalHeaders 把 (键, 值) 对按固定顺序折叠成小写规范化 map：
// 同键不同值时后写入者覆盖，保证喂给 ComputeRequestSHA256 的输入确定可复现。
func fuzzCanonicalHeaders(key, val string) map[string]string {
	return map[string]string{strings.ToLower(key): val}
}

// FuzzComputeRequestSHA256 喂入两组 (headers, payload, scheduledAt 存在性与微秒时间点)：
// 当两组语义输入任意一维不同（规范化 map 不相等、原始 payload 字节不相等、
// 或微秒级 scheduledAt 存在性/时间点不同）时，指纹永不因拼接边界歧义产生相同摘要；
// 语义输入完全相同时指纹必须确定相等。
func FuzzComputeRequestSHA256(f *testing.F) {
	f.Add("a", "1", "b", "2", []byte(`{"x":1}`), []byte(`{"x":2}`), int64(1000), true, int64(1000), true)
	f.Add("ab", "c", "a", "bc", []byte("p1"), []byte("p1"), int64(0), true, int64(0), false)
	f.Add("a", "b", "a", "b", []byte("shared"), []byte("shared"), int64(-5), false, int64(7), true)
	f.Fuzz(func(t *testing.T, keyA, valA, keyB, valB string, payloadA, payloadB []byte, microsA int64, hasSchedA bool, microsB int64, hasSchedB bool) {
		headersA := fuzzCanonicalHeaders(keyA, valA)
		headersB := fuzzCanonicalHeaders(keyB, valB)

		semanticEqual := maps.Equal(headersA, headersB) &&
			bytes.Equal(payloadA, payloadB) &&
			hasSchedA == hasSchedB &&
			(!hasSchedA || microsA == microsB)

		digestA := domain.ComputeRequestSHA256(
			domain.ComputePayloadSHA256(payloadA), headersA, 5,
			optionalFuzzTime(hasSchedA, microsA), nil,
		)
		digestB := domain.ComputeRequestSHA256(
			domain.ComputePayloadSHA256(payloadB), headersB, 5,
			optionalFuzzTime(hasSchedB, microsB), nil,
		)

		if semanticEqual {
			if digestA != digestB {
				t.Fatalf("equal semantic inputs produced different fingerprints: headers=%v payloadA=%q payloadB=%q hasSchedA=%v microsA=%d hasSchedB=%v microsB=%d",
					headersA, payloadA, payloadB, hasSchedA, microsA, hasSchedB, microsB)
			}
			return
		}
		if digestA == digestB {
			t.Fatalf("distinct semantic inputs collided: headersA=%v headersB=%v payloadA=%q payloadB=%q schedA=%v schedB=%v",
				headersA, headersB, payloadA, payloadB, optionalFuzzTime(hasSchedA, microsA), optionalFuzzTime(hasSchedB, microsB))
		}
	})
}

func optionalFuzzTime(has bool, micros int64) *time.Time {
	if !has {
		return nil
	}
	ts := time.UnixMicro(micros).UTC()
	return &ts
}
