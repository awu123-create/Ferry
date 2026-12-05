package httpclient_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/httpclient"
)

// FuzzSanitizeUTF8 验证响应片段清洗的清洗后不变量：永不 panic；maxBytes <= 0 必返回空串；
// maxBytes > 0 时返回值 100% 合法 UTF-8、不含 NUL 字节且字节长度严格不超上限。
func FuzzSanitizeUTF8(f *testing.F) {
	f.Add([]byte("plain text"), 16, false)
	f.Add([]byte{0xff, 0xfe, 0x00, 'a'}, 4, true)
	f.Add([]byte("中文截断在半个字符"), 6, true)
	f.Add([]byte(nil), 0, true)
	f.Fuzz(func(t *testing.T, raw []byte, maxBytes int, truncated bool) {
		got := httpclient.SanitizeUTF8ForTest(raw, maxBytes, truncated)
		if maxBytes <= 0 {
			if got != "" {
				t.Fatalf("maxBytes=%d must yield empty string, got %q", maxBytes, got)
			}
			return
		}
		if !utf8.ValidString(got) {
			t.Fatalf("sanitized snippet is not valid UTF-8: %q", got)
		}
		if strings.ContainsRune(got, '\x00') {
			t.Fatalf("sanitized snippet contains NUL: %q", got)
		}
		if len(got) > maxBytes {
			t.Fatalf("sanitized snippet exceeds byte limit: len=%d maxBytes=%d got %q", len(got), maxBytes, got)
		}
	})
}

// FuzzParseRetryAfter 验证 Retry-After 解析的边界收敛：永不 panic；
// 非 429/503 或多值头（hasExtra）必返回 nil；凡返回非 nil，
// 必满足 0 <= *got <= domain.MaxRetryAfter，交由上层封顶退避。
func FuzzParseRetryAfter(f *testing.F) {
	f.Add(429, "120", "", false, int64(50))
	f.Add(503, "Wed, 21 Oct 2026 07:28:00 GMT", "", false, int64(0))
	f.Add(500, "60", "", false, int64(0))
	f.Add(429, "60", "120", true, int64(0))
	f.Fuzz(func(t *testing.T, status int, headerVal, extraVal string, hasExtra bool, elapsedMs int64) {
		got := httpclient.ParseRetryAfterForTest(status, headerVal, extraVal, hasExtra, elapsedMs)
		if status != 429 && status != 503 {
			if got != nil {
				t.Fatalf("status %d must never parse Retry-After, got %v", status, *got)
			}
			return
		}
		if hasExtra {
			if got != nil {
				t.Fatalf("multi-value Retry-After header must be rejected, got %v", *got)
			}
			return
		}
		if got == nil {
			return
		}
		if *got < 0 || *got > domain.MaxRetryAfter {
			t.Fatalf("parsed Retry-After must stay within [0, %v], got %v", domain.MaxRetryAfter, *got)
		}
	})
}
