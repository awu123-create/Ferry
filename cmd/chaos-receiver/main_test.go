package main

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
)

const probePayload = `{"probe":"chaos"}`

// webhookResult 只保留测试断言读取的外部可观测结果。
type webhookResult struct {
	status        int
	retryAfter    string
	hasRetryAfter bool
}

// postWebhook 以真实 HTTP 请求打靶场 webhook，headers 为空表示不带任何 X-Ferry 请求头。
func postWebhook(t *testing.T, srv *httptest.Server, rawURL string, headers map[string]string) webhookResult {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+rawURL, bytes.NewReader([]byte(probePayload)))
	if err != nil {
		t.Fatalf("new request to %s: %v", rawURL, err)
	}
	for key, val := range headers {
		req.Header.Set(key, val)
	}

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do request to %s: %v", rawURL, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	result := webhookResult{status: resp.StatusCode}
	if retryAfter, ok := resp.Header["Retry-After"]; ok {
		result.hasRetryAfter = true
		if len(retryAfter) > 0 {
			result.retryAfter = retryAfter[0]
		}
	}
	return result
}

// fetchTaskCount 读取靶场 /stats/{task_id} 的累计接收次数；任务无统计时 ok 为 false。
func fetchTaskCount(t *testing.T, srv *httptest.Server, taskID string) (count int, ok bool) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/stats/"+taskID, nil)
	if err != nil {
		t.Fatalf("new stats request: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("get task stats: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusNotFound {
			return 0, false
		}
		t.Fatalf("expected 200 or 404 on /stats/{task_id}, got %d", resp.StatusCode)
	}

	var stat taskDeliveryStat
	if err := json.UnmarshalRead(resp.Body, &stat); err != nil {
		t.Fatalf("decode task stats: %v", err)
	}
	return stat.Count, true
}

// fetchTotalReceived 读取靶场 /stats 的全局累计接收次数。
func fetchTotalReceived(t *testing.T, srv *httptest.Server) int {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/stats", nil)
	if err != nil {
		t.Fatalf("new stats request: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /stats, got %d", resp.StatusCode)
	}

	var stats struct {
		TotalReceived int `json:"total_received"`
	}
	if err := json.UnmarshalRead(resp.Body, &stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return stats.TotalReceived
}

// postReset 清空靶场全部统计，自动清零 fail_first 累计计数。
func postReset(t *testing.T, srv *httptest.Server) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/reset", nil)
	if err != nil {
		t.Fatalf("new reset request: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do reset request: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /reset, got %d", resp.StatusCode)
	}
}

func TestChaosReceiverSignatureAndStats(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	client := srv.Client()
	ctx := t.Context()

	rawBody := []byte(`{"z":1,   "a":"hello"}`)
	taskID := uuid.NewString()
	secret := "whsec_demo"
	ts := time.Now().Unix()
	sig := domain.Endpoint{SigningSecret: secret}.SignPayload(ts, rawBody)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/webhook?secret="+secret, bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-Ferry-Task-ID", taskID)
	req.Header.Set("X-Ferry-Attempt", "1")
	req.Header.Set("X-Ferry-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Ferry-Signature", sig)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	statsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/stats/"+taskID, nil)
	if err != nil {
		t.Fatalf("new stats request: %v", err)
	}
	statsResp, err := client.Do(statsReq)
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() {
		_ = statsResp.Body.Close()
	}()
	if statsResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /stats/{task_id}, got %d", statsResp.StatusCode)
	}

	var stat taskDeliveryStat
	if err := json.UnmarshalRead(statsResp.Body, &stat); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stat.Count != 1 || !stat.SignatureChecked || !stat.SignatureValid {
		t.Fatalf("unexpected stats: %+v", stat)
	}
	if stat.LastPayloadSHA256 != domain.ComputePayloadSHA256(rawBody) {
		t.Fatalf("payload sha256 mismatch: %s", stat.LastPayloadSHA256)
	}

	// 错误签名必须返回 401，且统计中的 LastStatus 同步记录为 401。
	badTaskID := uuid.NewString()
	badReq, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/webhook?secret="+secret, bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("new bad request: %v", err)
	}
	badReq.Header.Set("X-Ferry-Task-ID", badTaskID)
	badReq.Header.Set("X-Ferry-Timestamp", strconv.FormatInt(ts, 10))
	badReq.Header.Set("X-Ferry-Signature", "sha256=deadbeef")

	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("do bad request: %v", err)
	}
	defer func() {
		_ = badResp.Body.Close()
	}()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid signature, got %d", badResp.StatusCode)
	}

	badStatsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/stats/"+badTaskID, nil)
	if err != nil {
		t.Fatalf("new bad stats request: %v", err)
	}
	badStatsResp, err := client.Do(badStatsReq)
	if err != nil {
		t.Fatalf("get bad stats: %v", err)
	}
	defer func() {
		_ = badStatsResp.Body.Close()
	}()
	var badStat taskDeliveryStat
	if err := json.UnmarshalRead(badStatsResp.Body, &badStat); err != nil {
		t.Fatalf("decode bad stats: %v", err)
	}
	if badStat.LastStatus != http.StatusUnauthorized || badStat.SignatureValid {
		t.Fatalf("expected recorded last_status=401 and signature_valid=false, got %+v", badStat)
	}

	// 未开启验签时，路径中的状态码覆盖应生效。
	failReq, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/webhook/400", bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("new 400 request: %v", err)
	}
	failResp, err := client.Do(failReq)
	if err != nil {
		t.Fatalf("do 400 request: %v", err)
	}
	defer func() {
		_ = failResp.Body.Close()
	}()
	if failResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on /webhook/400, got %d", failResp.StatusCode)
	}
}

func TestChaosReceiverFailFirstSequenceAndReset(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	taskID := uuid.NewString()
	headers := map[string]string{"X-Ferry-Task-ID": taskID}

	wantStatuses := []int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusOK}
	wantCounts := []int{1, 2, 3}
	for i, wantStatus := range wantStatuses {
		result := postWebhook(t, srv, "/webhook/500?fail_first=2", headers)
		if result.status != wantStatus {
			t.Fatalf("request %d: expected status %d, got %d", i+1, wantStatus, result.status)
		}
		if count, ok := fetchTaskCount(t, srv, taskID); !ok || count != wantCounts[i] {
			t.Fatalf("request %d: expected task count %d (recorded), got count=%d recorded=%t", i+1, wantCounts[i], count, ok)
		}
	}

	// POST /reset 清空全部统计后，同一 task_id 的 fail_first 计数从零重新累计。
	postReset(t, srv)
	if _, ok := fetchTaskCount(t, srv, taskID); ok {
		t.Fatal("expected task stats to be cleared after reset")
	}

	result := postWebhook(t, srv, "/webhook/500?fail_first=2", headers)
	if result.status != http.StatusInternalServerError {
		t.Fatalf("expected 500 after reset, got %d", result.status)
	}
	if count, ok := fetchTaskCount(t, srv, taskID); !ok || count != 1 {
		t.Fatalf("expected task count 1 after reset and one request, got count=%d recorded=%t", count, ok)
	}
}

func TestChaosReceiverFailFirstFallbackStatus(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	// 未显式指定错误码时，基础状态码 200 在注入失败期间兜底为 500。
	taskID := uuid.NewString()
	headers := map[string]string{"X-Ferry-Task-ID": taskID}
	wantStatuses := []int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusOK}
	for i, wantStatus := range wantStatuses {
		result := postWebhook(t, srv, "/webhook?fail_first=2", headers)
		if result.status != wantStatus {
			t.Fatalf("request %d: expected status %d, got %d", i+1, wantStatus, result.status)
		}
	}

	// fail_first=0 恒不失败，首次接收即返回 200。
	zeroID := uuid.NewString()
	zeroHeaders := map[string]string{"X-Ferry-Task-ID": zeroID}
	result := postWebhook(t, srv, "/webhook/500?fail_first=0", zeroHeaders)
	if result.status != http.StatusOK {
		t.Fatalf("expected 200 for fail_first=0, got %d", result.status)
	}
	if count, ok := fetchTaskCount(t, srv, zeroID); !ok || count != 1 {
		t.Fatalf("expected task count 1, got count=%d recorded=%t", count, ok)
	}
}

func TestChaosReceiverFailFirstRetryAfterHeader(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	taskID := uuid.NewString()
	headers := map[string]string{"X-Ferry-Task-ID": taskID}

	for i := 0; i < 2; i++ {
		result := postWebhook(t, srv, "/webhook/429?fail_first=2&retry_after=2", headers)
		if result.status != http.StatusTooManyRequests {
			t.Fatalf("request %d: expected 429, got %d", i+1, result.status)
		}
		if !result.hasRetryAfter || result.retryAfter != "2" {
			t.Fatalf("request %d: expected Retry-After 2 header, got %q (present=%t)", i+1, result.retryAfter, result.hasRetryAfter)
		}
	}

	// 第 N+1 次恢复 200 OK 时不携带 Retry-After 头。
	result := postWebhook(t, srv, "/webhook/429?fail_first=2&retry_after=2", headers)
	if result.status != http.StatusOK {
		t.Fatalf("expected 200 on third request, got %d", result.status)
	}
	if result.hasRetryAfter {
		t.Fatalf("expected no Retry-After header on recovered 200, got %q", result.retryAfter)
	}
}

func TestChaosReceiverFailRateBoundaries(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	// fail_rate=0 恒不失败：连续多次全部 200。
	zeroID := uuid.NewString()
	zeroHeaders := map[string]string{"X-Ferry-Task-ID": zeroID}
	for i := 0; i < 5; i++ {
		result := postWebhook(t, srv, "/webhook/500?fail_rate=0", zeroHeaders)
		if result.status != http.StatusOK {
			t.Fatalf("fail_rate=0 request %d: expected 200, got %d", i+1, result.status)
		}
	}
	if count, ok := fetchTaskCount(t, srv, zeroID); !ok || count != 5 {
		t.Fatalf("expected task count 5, got count=%d recorded=%t", count, ok)
	}

	// fail_rate=1 恒失败：连续多次全部 500。
	oneID := uuid.NewString()
	oneHeaders := map[string]string{"X-Ferry-Task-ID": oneID}
	for i := 0; i < 5; i++ {
		result := postWebhook(t, srv, "/webhook/500?fail_rate=1", oneHeaders)
		if result.status != http.StatusInternalServerError {
			t.Fatalf("fail_rate=1 request %d: expected 500, got %d", i+1, result.status)
		}
	}
	if count, ok := fetchTaskCount(t, srv, oneID); !ok || count != 5 {
		t.Fatalf("expected task count 5, got count=%d recorded=%t", count, ok)
	}
}

func TestChaosReceiverFailInjectionValidation(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	taskID := uuid.NewString()
	headers := map[string]string{"X-Ferry-Task-ID": taskID}

	cases := []struct {
		name    string
		rawURL  string
		headers map[string]string
	}{
		{
			name:    "fail_first_negative_skips_delay",
			rawURL:  "/webhook/500?fail_first=-1&delay_ms=5000",
			headers: headers,
		},
		{
			name:    "fail_first_not_integer",
			rawURL:  "/webhook/500?fail_first=abc",
			headers: headers,
		},
		{
			name:    "fail_first_empty_value",
			rawURL:  "/webhook/500?fail_first=",
			headers: headers,
		},
		{
			name:    "fail_first_missing_task_id",
			rawURL:  "/webhook/500?fail_first=2",
			headers: nil,
		},
		{
			name:    "fail_first_blank_task_id",
			rawURL:  "/webhook/500?fail_first=2",
			headers: map[string]string{"X-Ferry-Task-ID": "   "},
		},
		{
			name:    "fail_rate_below_range",
			rawURL:  "/webhook/500?fail_rate=-0.1",
			headers: headers,
		},
		{
			name:    "fail_rate_above_range",
			rawURL:  "/webhook/500?fail_rate=1.1",
			headers: headers,
		},
		{
			name:    "fail_rate_nan",
			rawURL:  "/webhook/500?fail_rate=NaN",
			headers: headers,
		},
		{
			name:    "fail_rate_inf",
			rawURL:  "/webhook/500?fail_rate=%2BInf",
			headers: headers,
		},
		{
			name:    "fail_rate_not_number",
			rawURL:  "/webhook/500?fail_rate=abc",
			headers: headers,
		},
		{
			name:    "fail_first_and_fail_rate_together",
			rawURL:  "/webhook/500?fail_first=1&fail_rate=0.5",
			headers: headers,
		},
		{
			name:    "fail_first_duplicate_key",
			rawURL:  "/webhook/500?fail_first=1&fail_first=2",
			headers: headers,
		},
		{
			name:    "fail_rate_duplicate_key",
			rawURL:  "/webhook/500?fail_rate=0.2&fail_rate=0.3",
			headers: headers,
		},
	}

	baseline := fetchTotalReceived(t, srv)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			started := time.Now()
			result := postWebhook(t, srv, tc.rawURL, tc.headers)
			if result.status != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d", result.status)
			}
			// 前置校验失败必须先于 delay_ms 睡眠返回。
			if elapsed := time.Since(started); elapsed > time.Second {
				t.Fatalf("invalid request took %v; delay_ms sleep must be skipped", elapsed)
			}
		})
	}
	if total := fetchTotalReceived(t, srv); total != baseline {
		t.Fatalf("invalid requests must not bump total_received: baseline %d, got %d", baseline, total)
	}
	if _, ok := fetchTaskCount(t, srv, taskID); ok {
		t.Fatal("invalid requests must not create task stats")
	}
}

func TestChaosReceiverFailFirstConcurrentAtomicity(t *testing.T) {
	rec := newReceiver(zap.NewNop(), config.ReceiverConfig{
		DefaultStatus: http.StatusOK,
	})
	srv := httptest.NewServer(rec.routes())
	defer srv.Close()

	taskID := uuid.NewString()
	headers := map[string]string{"X-Ferry-Task-ID": taskID}

	const totalRequests = 12
	const failFirst = 3

	results := make([]webhookResult, totalRequests)
	var wg sync.WaitGroup
	for i := range totalRequests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = postWebhook(t, srv, "/webhook/500?fail_first=3", headers)
		}()
	}
	wg.Wait()

	failed, ok := 0, 0
	for _, result := range results {
		switch result.status {
		case http.StatusInternalServerError:
			failed++
		case http.StatusOK:
			ok++
		default:
			t.Fatalf("unexpected concurrent status %d", result.status)
		}
	}
	if failed != failFirst || ok != totalRequests-failFirst {
		t.Fatalf("expected exactly %d 500 and %d 200 responses, got %d and %d", failFirst, totalRequests-failFirst, failed, ok)
	}
	if count, ok := fetchTaskCount(t, srv, taskID); !ok || count != totalRequests {
		t.Fatalf("expected task count %d, got count=%d recorded=%t", totalRequests, count, ok)
	}
}
