package integration_test

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

// TestRetryDeliveryIntegration 在真实 PG + Kafka + Redis 容器中验证 Milestone 2 退避重试主链路：
// 指数退避后成功、Retry-After 正向封顶、配额耗尽死信与 Deadline 硬截断。
func TestRetryDeliveryIntegration(t *testing.T) {
	shortBackoff := domain.BackoffPolicy{
		Base:        80 * time.Millisecond,
		Multiplier:  2,
		Cap:         300 * time.Millisecond,
		JitterRatio: 0.1,
		JitterCap:   30 * time.Millisecond,
	}

	var mu sync.Mutex
	var flakyHits int
	var retryAfterHits int
	var always500Hits int
	var retryAfterFirstAt, retryAfterSecondAt time.Time

	// 先注册下游关闭（LIFO 后执行）：退出或中途失败时先停 Worker/Forwarder/Relay 协程，最后才关模拟下游。
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/flaky":
			flakyHits++
			if flakyHits <= 2 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("boom"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		case "/retry-after":
			retryAfterHits++
			if retryAfterHits == 1 {
				retryAfterFirstAt = time.Now().UTC()
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			retryAfterSecondAt = time.Now().UTC()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		case "/always-500":
			always500Hits++
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(downstream.Close)

	h := newFlowHarnessWithBackoff(t, shortBackoff)

	h.relayRunner.start()
	h.forwarderRunner.start()
	h.workerRunner.start()

	createTask := func(t *testing.T, endpointID, path string, extra string) taskResp {
		t.Helper()
		code, body := h.doJSON(http.MethodPost, "/v1/tasks",
			[]byte(`{"endpoint_id":"`+endpointID+`","payload":{"path":"`+path+`"}`+extra+`}`),
			map[string]string{"Idempotency-Key": "retry-flow-" + path},
		)
		if code != http.StatusAccepted {
			t.Fatalf("create task for %s expected 202, got %d: %s", path, code, body)
		}
		var tr taskResp
		if err := json.Unmarshal(body, &tr); err != nil {
			t.Fatalf("decode task response: %v", err)
		}
		return tr
	}

	t.Run("exponential_backoff_recovers_on_third_attempt", func(t *testing.T) {
		ep := h.createEndpoint("flaky-endpoint", downstream.URL+"/flaky", "", 5000)
		task := createTask(t, ep.ID.String(), "flaky", "")

		waitUntil(t, defaultIntegrationWaitTime, "flaky task transitions to SUCCEEDED", func() bool {
			return h.getTask(task.ID).Status == string(domain.TaskStatusSucceeded)
		})

		mu.Lock()
		hits := flakyHits
		mu.Unlock()
		if hits != 3 {
			t.Fatalf("expected exactly 3 downstream hits, got %d", hits)
		}

		final := h.getTask(task.ID)
		if final.Attempt != 3 || final.LastError != "" {
			t.Fatalf("expected SUCCEEDED with attempt=3 and empty last_error, got %+v", final)
		}

		attempts := h.listAttempts(task.ID)
		if len(attempts) != 3 {
			t.Fatalf("expected 3 delivery attempts, got %+v", attempts)
		}
		for i, att := range attempts {
			if att.AttemptNo != i+1 {
				t.Fatalf("expected attempt_no sequence 1,2,3, got %+v", attempts)
			}
		}
		if attempts[0].HTTPStatus != http.StatusInternalServerError || attempts[1].HTTPStatus != http.StatusInternalServerError || attempts[2].HTTPStatus != http.StatusOK {
			t.Fatalf("unexpected attempt status codes: %+v", attempts)
		}
	})

	t.Run("retry_after_header_defers_second_attempt", func(t *testing.T) {
		ep := h.createEndpoint("retry-after-endpoint", downstream.URL+"/retry-after", "", 5000)
		task := createTask(t, ep.ID.String(), "retry-after", "")

		waitUntil(t, defaultIntegrationWaitTime, "retry-after task transitions to SUCCEEDED", func() bool {
			return h.getTask(task.ID).Status == string(domain.TaskStatusSucceeded)
		})

		mu.Lock()
		hits := retryAfterHits
		firstAt, secondAt := retryAfterFirstAt, retryAfterSecondAt
		mu.Unlock()
		if hits != 2 {
			t.Fatalf("expected exactly 2 downstream hits, got %d", hits)
		}

		// 第二次请求必须不早于 Retry-After: 1 指定的 1s 间隔到达（留 20ms 计时容差防抖）。
		gap := secondAt.Sub(firstAt)
		if gap < time.Second-20*time.Millisecond {
			t.Fatalf("expected second attempt deferred by >= 1s, got gap %v", gap)
		}

		final := h.getTask(task.ID)
		if final.Attempt != 2 {
			t.Fatalf("expected SUCCEEDED with attempt=2, got %+v", final)
		}
	})

	t.Run("exhausted_max_attempts_dead_letters", func(t *testing.T) {
		ep := h.createEndpoint("always-500-endpoint", downstream.URL+"/always-500", "", 5000)
		task := createTask(t, ep.ID.String(), "always-500", `,"max_attempts":2`)

		waitUntil(t, defaultIntegrationWaitTime, "always-500 task transitions to DEAD_LETTER", func() bool {
			return h.getTask(task.ID).Status == string(domain.TaskStatusDeadLetter)
		})

		final := h.getTask(task.ID)
		if final.LastError != domain.DeadLetterReasonMaxAttemptsExhausted || final.Attempt != 2 {
			t.Fatalf("expected DEAD_LETTER MAX_ATTEMPTS_EXHAUSTED with attempt=2, got %+v", final)
		}

		mu.Lock()
		hits := always500Hits
		mu.Unlock()
		if hits != 2 {
			t.Fatalf("expected exactly 2 downstream hits before dead letter, got %d", hits)
		}
	})
}

// TestRetryDeliveryDeadlineTruncationIntegration 验证算出的重试点越过 DeadlineAt 时立即硬截断：
// 首次失败后不再发起第二次请求，直接转入 DEAD_LETTER（TTL_EXPIRED）。
// 使用首次退避 30s 与 deadline 5s 的组合，保证首次投递稳定落在 Deadline 内而重试点稳定越界。
func TestRetryDeliveryDeadlineTruncationIntegration(t *testing.T) {
	var mu sync.Mutex
	var deadline500Hits int

	// 先注册下游关闭（LIFO 后执行）：退出或中途失败时先停 Worker/Forwarder/Relay 协程，最后才关模拟下游。
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		deadline500Hits++
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(downstream.Close)

	h := newFlowHarnessWithBackoff(t, domain.BackoffPolicy{
		Base:        30 * time.Second,
		Multiplier:  2,
		Cap:         time.Minute,
		JitterRatio: 0.1,
		JitterCap:   30 * time.Millisecond,
	})

	h.relayRunner.start()
	h.forwarderRunner.start()
	h.workerRunner.start()

	ep := h.createEndpoint("deadline-500-endpoint", downstream.URL+"/deadline-500", "", 5000)
	deadlineAt := time.Now().UTC().Add(5 * time.Second)
	code, body := h.doJSON(http.MethodPost, "/v1/tasks",
		[]byte(`{"endpoint_id":"`+ep.ID.String()+`","payload":{"k":1},"deadline_at":"`+deadlineAt.Format(time.RFC3339)+`"}`),
		map[string]string{"Idempotency-Key": "retry-flow-deadline"},
	)
	if code != http.StatusAccepted {
		t.Fatalf("create deadline task expected 202, got %d: %s", code, body)
	}
	var task taskResp
	if err := json.Unmarshal(body, &task); err != nil {
		t.Fatalf("decode task response: %v", err)
	}

	waitUntil(t, defaultIntegrationWaitTime, "deadline task transitions to DEAD_LETTER", func() bool {
		return h.getTask(task.ID).Status == string(domain.TaskStatusDeadLetter)
	})

	final := h.getTask(task.ID)
	if final.LastError != domain.DeadLetterReasonDeadlineExceeded {
		t.Fatalf("expected DEAD_LETTER TTL_EXPIRED, got %+v", final)
	}

	mu.Lock()
	hits := deadline500Hits
	mu.Unlock()
	if hits != 1 {
		t.Fatalf("expected exactly 1 downstream hit before deadline truncation, got %d", hits)
	}
}
