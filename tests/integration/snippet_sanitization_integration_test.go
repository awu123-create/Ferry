package integration_test

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

// TestSnippetUTF8SanitizationSurvivesPostgresIntegration 端到端验证：
// 下游返回含 NUL 与跨 1024B 截断边界中文的响应时，出站适配器清洗后的片段
// 正常落库 task_attempts，不触发 PostgreSQL SQLSTATE 22021。
func TestSnippetUTF8SanitizationSurvivesPostgresIntegration(t *testing.T) {
	h := newFlowHarness(t)

	// "ok\x00" + 1019 个 'a' 共 1022 字节，随后 3 字节中文跨越 1024 截断边界被劈断。
	body := []byte("ok\x00")
	body = append(body, []byte(strings.Repeat("a", 1019))...)
	body = append(body, []byte("中")...)
	body = append(body, []byte("tail")...)

	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(body)
	}))
	t.Cleanup(downstream.Close)

	h.relayRunner.start()
	h.workerRunner.start()

	ep := h.createEndpoint("snippet-utf8", downstream.URL, "", 5000)
	code, task := h.createTaskWithDeliverAt(ep.ID, "snippet-utf8-1", nil)
	if code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", code)
	}

	// 400 不可重试：任务应转入 DEAD_LETTER 且尝试流水已落库（未触发 22021）。
	waitUntil(t, defaultIntegrationWaitTime, "task reaches DEAD_LETTER with sanitized snippet persisted", func() bool {
		return h.getTask(task.ID).Status == string(domain.TaskStatusDeadLetter)
	})

	db, err := sql.Open("pgx", h.pgDSN)
	if err != nil {
		t.Fatalf("open raw pg conn: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var attempts int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM task_attempts WHERE task_id = $1", task.ID,
	).Scan(&attempts); err != nil {
		t.Fatalf("count task_attempts failed: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("expected 1 delivery attempt row persisted, got %d", attempts)
	}

	var snippet string
	if err := db.QueryRowContext(ctx,
		"SELECT response_snippet FROM task_attempts WHERE task_id = $1 ORDER BY id DESC LIMIT 1", task.ID,
	).Scan(&snippet); err != nil {
		t.Fatalf("select response_snippet failed: %v", err)
	}

	// 期望片段：NUL 替换为 U+FFFD，残缺中文前缀被丢弃，恰好 1024 字节且不含 NUL。
	want := "ok\uFFFD" + strings.Repeat("a", 1019)
	if snippet != want {
		t.Fatalf("unexpected persisted snippet: len=%d want len=%d prefix=%q suffix=%q",
			len(snippet), len(want), snippet[:min(32, len(snippet))], snippet[max(0, len(snippet)-16):])
	}
	if strings.ContainsRune(snippet, 0) {
		t.Fatal("persisted snippet still contains NUL byte")
	}
}
