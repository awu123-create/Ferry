package domain_test

import (
	"bytes"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestNewTask_PastDeliverAtUsesNowForDefaultDeadlineAndValidatesHeaders(t *testing.T) {
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	// 传入两天前的 deliver_at：默认 deadline 应以 now + DefaultWindow 算，不致一出生就过期；
	// 自定义 Headers 键名统一规范化为 ASCII 小写。
	pastDeliverAt := now.Add(-48 * time.Hour)
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "past-1",
		RawPayload:     []byte(`{"ok":true}`),
		Headers:        map[string]string{"X-Trace-ID": "abc-123"},
		DeliverAt:      &pastDeliverAt,
		MaxAttempts:    1,
		DefaultWindow:  24 * time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask with past deliver_at failed: %v", err)
	}
	wantDeadline := now.Add(24 * time.Hour)
	if !task.DeadlineAt.Equal(wantDeadline) {
		t.Fatalf("expected deadline %v, got %v", wantDeadline, task.DeadlineAt)
	}
	if task.Headers["x-trace-id"] != "abc-123" || len(task.Headers) != 1 {
		t.Fatalf("expected lowercased header key stored, got %+v", task.Headers)
	}

	// 非法 header 名、含 CRLF 的 header 值、保留头与大小写归并重名均应返回 ErrValidation。
	badHeaders := []map[string]string{
		{"": "empty-name"},
		{"Bad Header": "space"},
		{"X-Inject": "ok\r\nEvil: 1"},
		{"X-Null": "a\x00b"},
		{"Host": "evil.example.com"},
		{"Content-Length": "0"},
		{"Transfer-Encoding": "chunked"},
		{"X-Ferry-Signature": "sha256=spoofed"},
		{"X-Ferry-Task-ID": "spoofed"},
		{"X-Trace": "1", "x-trace": "2"},
	}
	for _, hdrs := range badHeaders {
		_, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "bad-hdr",
			RawPayload:     []byte(`{"ok":true}`),
			Headers:        hdrs,
			MaxAttempts:    1,
			DefaultWindow:  time.Hour,
			Now:            now,
		})
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for headers %v, got %v", hdrs, err)
		}
		var valErr domain.ValidationError
		if !errors.As(err, &valErr) || valErr.Field != "headers" {
			t.Fatalf("expected ValidationError on headers, got %v", err)
		}
	}
}

func TestTask_VerifyIdempotentReplayChecksRequestFingerprint(t *testing.T) {
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	newTask := func(key string, mutate func(*domain.NewTaskParams)) domain.Task {
		params := domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: key,
			RawPayload:     []byte(`{"k":1}`),
			Headers:        map[string]string{"X-Env": "prod"},
			MaxAttempts:    3,
			DefaultWindow:  time.Hour,
			Now:            now,
		}
		if mutate != nil {
			mutate(&params)
		}
		task, err := domain.NewTask(params)
		if err != nil {
			t.Fatalf("NewTask(%s) failed: %v", key, err)
		}
		return task
	}

	existing := newTask("idem-hdr", nil)

	// 大小写不同的等价 headers 与原样重试（即使隔数秒推进服务端时钟）指纹完全一致。
	equivalent := newTask("idem-hdr", func(p *domain.NewTaskParams) {
		p.Headers = map[string]string{"x-env": "prod"}
		p.Now = now.Add(37 * time.Second)
	})
	if err := existing.VerifyIdempotentReplay(equivalent); err != nil {
		t.Fatalf("expected equivalent retry to pass, got %v", err)
	}

	// 同一 Idempotency-Key 修改 headers、max_attempts、deliver_at、deadline_at 任一入参均视为冲突。
	conflicts := []struct {
		name   string
		mutate func(*domain.NewTaskParams)
	}{
		{
			name:   "different_header_value",
			mutate: func(p *domain.NewTaskParams) { p.Headers = map[string]string{"x-env": "staging"} },
		},
		{
			name:   "different_max_attempts",
			mutate: func(p *domain.NewTaskParams) { p.MaxAttempts = 4 },
		},
		{
			name: "explicit_deliver_at_mixing_immediate_task",
			mutate: func(p *domain.NewTaskParams) {
				deliverAt := now.Add(time.Hour)
				p.DeliverAt = &deliverAt
			},
		},
		{
			name: "explicit_deadline_at_mixing_default_window",
			mutate: func(p *domain.NewTaskParams) {
				deadlineAt := now.Add(2 * time.Hour)
				p.DeadlineAt = &deadlineAt
			},
		},
	}
	for _, tc := range conflicts {
		t.Run(tc.name, func(t *testing.T) {
			candidate := newTask("idem-hdr", tc.mutate)
			if err := existing.VerifyIdempotentReplay(candidate); !errors.Is(err, domain.ErrIdempotencyConflict) {
				t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
			}
		})
	}

	// Endpoint 或 IdempotencyKey 不匹配时返回字段级 ValidationError，而非指纹冲突。
	mismatch := newTask("idem-other", nil)
	if err := existing.VerifyIdempotentReplay(mismatch); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation on key mismatch, got %v", err)
	}

	// 旧数据无指纹（RequestSHA256 为空）时宁可拒绝也不误判为幂等。
	legacy := existing
	legacy.RequestSHA256 = ""
	if err := legacy.VerifyIdempotentReplay(equivalent); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict for empty fingerprint, got %v", err)
	}
}

func TestComputeRequestSHA256IsServerClockInvariant(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	deliverAt := now.Add(2 * time.Hour)
	deadlineAt := now.Add(24 * time.Hour)
	payloadSHA := domain.ComputePayloadSHA256([]byte(`{"k":1}`))
	otherPayloadSHA := domain.ComputePayloadSHA256([]byte(`{"k":2}`))
	base := domain.ComputeRequestSHA256(payloadSHA, map[string]string{"x-env": "prod"}, 6, &deliverAt, &deadlineAt)

	if got := domain.ComputeRequestSHA256(payloadSHA, map[string]string{"x-env": "prod"}, 6, &deliverAt, &deadlineAt); got != base {
		t.Fatalf("expected deterministic fingerprint, got %s vs %s", got, base)
	}
	if got := domain.ComputeRequestSHA256(payloadSHA, nil, 6, &deliverAt, &deadlineAt); got != domain.ComputeRequestSHA256(payloadSHA, map[string]string{}, 6, &deliverAt, &deadlineAt) {
		t.Fatalf("expected nil and empty headers to share fingerprint, got %s", got)
	}
	skewed := deliverAt.Add(413 * time.Nanosecond)
	skewedDeadline := deadlineAt.Add(97 * time.Nanosecond)
	if got := domain.ComputeRequestSHA256(payloadSHA, map[string]string{"x-env": "prod"}, 6, &skewed, &skewedDeadline); got != base {
		t.Fatalf("expected sub-microsecond skew to truncate, got %s vs %s", got, base)
	}

	cases := []struct {
		name       string
		payloadSHA string
		headers    map[string]string
		deliver    *time.Time
		deadline   *time.Time
	}{
		{name: "nil_deliver_at", deliver: nil, deadline: &deadlineAt},
		{name: "nil_deadline_at", deliver: &deliverAt, deadline: nil},
		{name: "changed_payload", payloadSHA: otherPayloadSHA, deliver: &deliverAt, deadline: &deadlineAt},
		{name: "changed_header_value", headers: map[string]string{"x-env": "staging"}, deliver: &deliverAt, deadline: &deadlineAt},
		{name: "changed_deliver_at", deliver: ptrTime(deliverAt.Add(time.Minute)), deadline: &deadlineAt},
		{name: "changed_deadline_at", deliver: &deliverAt, deadline: ptrTime(deadlineAt.Add(time.Minute))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sha := tc.payloadSHA
			if sha == "" {
				sha = payloadSHA
			}
			headers := tc.headers
			if headers == nil {
				headers = map[string]string{"x-env": "prod"}
			}
			if got := domain.ComputeRequestSHA256(sha, headers, 6, tc.deliver, tc.deadline); got == base {
				t.Fatalf("expected distinct fingerprint for %s", tc.name)
			}
		})
	}
}

func TestNewTask_TruncatesTimestampsToMicrosecond(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC).Add(1234 * time.Nanosecond)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "micro-trunc",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	if !ep.CreatedAt.Equal(now.Truncate(time.Microsecond)) {
		t.Fatalf("expected endpoint timestamps truncated to microsecond, got %v", ep.CreatedAt)
	}

	deliverAt := now.Add(time.Hour)
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "micro-trunc-1",
		RawPayload:     []byte(`{"ok":true}`),
		DeliverAt:      &deliverAt,
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	want := now.Truncate(time.Microsecond)
	if !task.CreatedAt.Equal(want) || !task.UpdatedAt.Equal(want) || !task.NextRunAt.Equal(deliverAt.Truncate(time.Microsecond)) {
		t.Fatalf("expected task timestamps truncated to microsecond, got created=%v updated=%v next=%v", task.CreatedAt, task.UpdatedAt, task.NextRunAt)
	}

	// 同一毫秒内重复 ApplyUpdate：UpdatedAt 只至少推进 1 微秒，不再残留纳秒尾差。
	qps := 120.0
	first := now.Add(2 * time.Microsecond)
	if err := ep.ApplyUpdate(domain.UpdateEndpointParams{RateLimitQPS: &qps}, first); err != nil {
		t.Fatalf("ApplyUpdate failed: %v", err)
	}
	if err := ep.ApplyUpdate(domain.UpdateEndpointParams{RateLimitQPS: &qps}, first); err != nil {
		t.Fatalf("ApplyUpdate same-timestamp failed: %v", err)
	}
	if !ep.UpdatedAt.Equal(first.Truncate(time.Microsecond).Add(time.Microsecond)) {
		t.Fatalf("expected colliding updated_at to advance by 1us, got %v", ep.UpdatedAt)
	}
}

func TestTask_EvaluatePreDeliveryClockSkewToleranceAndRecordOutcome3xx(t *testing.T) {
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "skew-1",
		RawPayload:     []byte(`{"k":1}`),
		MaxAttempts:    3,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}

	// Worker 时钟比 API 慢 500ms（在 1s 容差内）：应允许投递而非误判早到。
	withinSkew, err := task.EvaluatePreDelivery(ep, now.Add(-500*time.Millisecond))
	if err != nil || !withinSkew.ShouldDeliver {
		t.Fatalf("expected delivery within clock skew tolerance, got decision=%+v err=%v", withinSkew, err)
	}

	// 明显未到触发时间（提前 5s）：应拦截为 EarlyArrival。
	tooEarly, err := task.EvaluatePreDelivery(ep, now.Add(-5*time.Second))
	if err != nil || !tooEarly.EarlyArrival {
		t.Fatalf("expected EarlyArrival beyond tolerance, got decision=%+v err=%v", tooEarly, err)
	}

	// 3xx 重定向（不跟随）直接转入 DEAD_LETTER 且不触发熔断计数。
	tr, err := task.RecordOutcome(domain.DeliveryResult{
		HTTPStatus:   302,
		DurationMs:   8,
		ErrorKind:    domain.AttemptErrorHTTP3xx,
		ErrorMessage: "HTTP 302 (redirect not followed)",
	}, domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}, now)
	if err != nil {
		t.Fatalf("RecordOutcome failed: %v", err)
	}
	if tr.NextStatus != domain.TaskStatusDeadLetter || tr.LastError != domain.DeadLetterReasonUnexpectedRedirect || tr.CircuitRetryable {
		t.Fatalf("unexpected 3xx transition: %+v", tr)
	}
}

func TestNewTask_ValidatesJSONPayloadStrictly(t *testing.T) {
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	cases := []struct {
		name    string
		payload []byte
	}{
		{name: "empty", payload: nil},
		{name: "broken_syntax", payload: []byte(`{"ok":`)},
		{name: "duplicate_key", payload: []byte(`{"amount":100,"amount":9999}`)},
		{name: "invalid_utf8", payload: []byte("{\"msg\":\"\xff\"}")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := domain.NewTask(domain.NewTaskParams{
				Endpoint:       ep,
				IdempotencyKey: "bad-json-" + tc.name,
				RawPayload:     tc.payload,
				MaxAttempts:    1,
				DefaultWindow:  time.Hour,
				Now:            now,
			})
			if !errors.Is(err, domain.ErrValidation) {
				t.Fatalf("expected ErrValidation for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestNewTask_DeliverAtWindowBounds(t *testing.T) {
	now := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	const maxWindow = 30 * 24 * time.Hour
	validCases := []struct {
		name         string
		deliverAt    time.Time
		wantDeadline time.Time
	}{
		{
			name:         "equal_now_immediate",
			deliverAt:    now,
			wantDeadline: now.Add(24 * time.Hour),
		},
		{
			name:         "future_ten_minutes",
			deliverAt:    now.Add(10 * time.Minute),
			wantDeadline: now.Add(10*time.Minute + 24*time.Hour),
		},
		{
			name:         "exact_thirty_days_boundary",
			deliverAt:    now.Add(maxWindow),
			wantDeadline: now.Add(maxWindow + 24*time.Hour),
		},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			deliverAt := tc.deliverAt
			task, err := domain.NewTask(domain.NewTaskParams{
				Endpoint:       ep,
				IdempotencyKey: "deliver-" + tc.name,
				RawPayload:     []byte(`{"ok":true}`),
				DeliverAt:      &deliverAt,
				MaxAttempts:    1,
				DefaultWindow:  24 * time.Hour,
				Now:            now,
			})
			if err != nil {
				t.Fatalf("NewTask(%s) unexpected error: %v", tc.name, err)
			}
			if !task.NextRunAt.Equal(tc.deliverAt) {
				t.Fatalf("expected NextRunAt=%v, got %v", tc.deliverAt, task.NextRunAt)
			}
			if !task.DeadlineAt.Equal(tc.wantDeadline) {
				t.Fatalf("expected DeadlineAt=%v, got %v", tc.wantDeadline, task.DeadlineAt)
			}
		})
	}

	t.Run("beyond_thirty_days_rejected", func(t *testing.T) {
		tooFar := now.Add(maxWindow + time.Millisecond)
		_, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "deliver-too-far",
			RawPayload:     []byte(`{"ok":true}`),
			DeliverAt:      &tooFar,
			MaxAttempts:    1,
			DefaultWindow:  24 * time.Hour,
			Now:            now,
		})
		var valErr domain.ValidationError
		if !errors.As(err, &valErr) || valErr.Field != "deliver_at" {
			t.Fatalf("expected ValidationError on deliver_at, got %v", err)
		}
	})

	t.Run("explicit_deadline_must_exceed_future_deliver_at", func(t *testing.T) {
		future := now.Add(2 * time.Hour)
		badDeadline := future
		_, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "deliver-bad-deadline",
			RawPayload:     []byte(`{"ok":true}`),
			DeliverAt:      &future,
			DeadlineAt:     &badDeadline,
			MaxAttempts:    1,
			DefaultWindow:  24 * time.Hour,
			Now:            now,
		})
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation when deadline_at <= deliver_at, got %v", err)
		}
	})
}

func TestTask_EvaluatePreDeliveryStrictForScheduledAndRetryingTasks(t *testing.T) {
	now := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "scheduled-guard",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	futureDeliverAt := now.Add(10 * time.Second)
	scheduled, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "sched-strict-1",
		RawPayload:     []byte(`{"k":1}`),
		DeliverAt:      &futureDeliverAt,
		MaxAttempts:    3,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask(scheduled) failed: %v", err)
	}

	immediate, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: "imm-skew-1",
		RawPayload:     []byte(`{"k":1}`),
		MaxAttempts:    3,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask(immediate) failed: %v", err)
	}

	retrying := immediate
	retrying.Status = domain.TaskStatusRetrying
	retrying.Attempt = 1
	retrying.NextRunAt = now.Add(5 * time.Second)

	cases := []struct {
		name              string
		task              domain.Task
		evalNow           time.Time
		wantEarlyArrival  bool
		wantShouldDeliver bool
	}{
		{
			name:             "scheduled_500ms_early_blocked",
			task:             scheduled,
			evalNow:          futureDeliverAt.Add(-500 * time.Millisecond),
			wantEarlyArrival: true,
		},
		{
			name:             "scheduled_1ms_early_blocked",
			task:             scheduled,
			evalNow:          futureDeliverAt.Add(-time.Millisecond),
			wantEarlyArrival: true,
		},
		{
			name:              "scheduled_exact_due_allowed",
			task:              scheduled,
			evalNow:           futureDeliverAt,
			wantShouldDeliver: true,
		},
		{
			name:             "retrying_500ms_early_blocked",
			task:             retrying,
			evalNow:          retrying.NextRunAt.Add(-500 * time.Millisecond),
			wantEarlyArrival: true,
		},
		{
			name:              "immediate_500ms_clock_skew_allowed",
			task:              immediate,
			evalNow:           now.Add(-500 * time.Millisecond),
			wantShouldDeliver: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision, err := tc.task.EvaluatePreDelivery(ep, tc.evalNow)
			if err != nil {
				t.Fatalf("EvaluatePreDelivery failed: %v", err)
			}
			if decision.EarlyArrival != tc.wantEarlyArrival || decision.ShouldDeliver != tc.wantShouldDeliver {
				t.Fatalf("got decision=%+v, want EarlyArrival=%v ShouldDeliver=%v", decision, tc.wantEarlyArrival, tc.wantShouldDeliver)
			}
		})
	}
}

func TestTask_RecordOutcomeRetrySettlement(t *testing.T) {
	now := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "retry-orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	// 零头占比为 0 的策略：RETRYING 的 NextRunAt 可精确断言为 now + 5s。
	noJitter := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}
	if err := noJitter.Validate(); err != nil {
		t.Fatalf("noJitter backoff must be valid, got %v", err)
	}

	newTask := func(t *testing.T, maxAttempts int, deadlineAt time.Time) domain.Task {
		t.Helper()
		task, err := domain.NewTask(domain.NewTaskParams{
			Endpoint:       ep,
			IdempotencyKey: "retry-" + uuid.NewString(),
			RawPayload:     []byte(`{"k":1}`),
			MaxAttempts:    maxAttempts,
			DeadlineAt:     &deadlineAt,
			DefaultWindow:  time.Hour,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("NewTask failed: %v", err)
		}
		return task
	}

	t.Run("retrying_advances_task_next_run_at", func(t *testing.T) {
		task := newTask(t, 6, now.Add(time.Hour))
		tr, err := task.RecordOutcome(domain.DeliveryResult{
			HTTPStatus:   500,
			DurationMs:   30,
			ErrorKind:    domain.AttemptErrorHTTP5xx,
			ErrorMessage: "HTTP 500",
		}, noJitter, now)
		if err != nil {
			t.Fatalf("RecordOutcome failed: %v", err)
		}
		wantNextRunAt := now.Add(5 * time.Second)
		if tr.NextStatus != domain.TaskStatusRetrying || !tr.NextRunAt.Equal(wantNextRunAt) || tr.LastError != "HTTP 500" {
			t.Fatalf("unexpected transition: %+v", tr)
		}
		if !tr.CircuitRetryable || tr.CompletedAt != nil {
			t.Fatalf("expected CircuitRetryable without CompletedAt, got %+v", tr)
		}
		if task.Status != domain.TaskStatusRetrying || !task.NextRunAt.Equal(wantNextRunAt) || task.Attempt != 1 {
			t.Fatalf("unexpected task aggregate after retrying: %+v", task)
		}
	})

	t.Run("max_attempts_exhausted_precedes_deadline_exceeded", func(t *testing.T) {
		// 末次可重试失败已跨过 DeadlineAt：仍按尝试配额耗尽记 MAX_ATTEMPTS_EXHAUSTED，优先于 TTL_EXPIRED。
		task := newTask(t, 2, now.Add(time.Minute))
		task.Status = domain.TaskStatusRetrying
		task.Attempt = 1
		late := now.Add(2 * time.Minute)
		tr, err := task.RecordOutcome(domain.DeliveryResult{
			ErrorKind:    domain.AttemptErrorTimeout,
			ErrorMessage: "context deadline exceeded",
		}, noJitter, late)
		if err != nil {
			t.Fatalf("RecordOutcome failed: %v", err)
		}
		if tr.NextStatus != domain.TaskStatusDeadLetter || tr.LastError != domain.DeadLetterReasonMaxAttemptsExhausted || !tr.CircuitRetryable {
			t.Fatalf("expected MAX_ATTEMPTS_EXHAUSTED dead letter, got %+v", tr)
		}
		if tr.CompletedAt == nil || !tr.CompletedAt.Equal(late) {
			t.Fatalf("expected CompletedAt = %v, got %v", late, tr.CompletedAt)
		}
	})

	t.Run("next_run_at_reaching_deadline_hard_truncates_to_ttl_expired", func(t *testing.T) {
		// 首次失败算出的 NextRunAt 恰好等于 DeadlineAt：立即硬截断进死信，不覆盖 NextRunAt。
		deadline := now.Add(5 * time.Second)
		task := newTask(t, 6, deadline)
		originalNextRunAt := task.NextRunAt
		tr, err := task.RecordOutcome(domain.DeliveryResult{
			HTTPStatus:   500,
			ErrorKind:    domain.AttemptErrorHTTP5xx,
			ErrorMessage: "HTTP 500",
		}, noJitter, now)
		if err != nil {
			t.Fatalf("RecordOutcome failed: %v", err)
		}
		if tr.NextStatus != domain.TaskStatusDeadLetter || tr.LastError != domain.DeadLetterReasonDeadlineExceeded || !tr.CircuitRetryable {
			t.Fatalf("expected TTL_EXPIRED dead letter at next_run_at == deadline, got %+v", tr)
		}
		if !task.NextRunAt.Equal(originalNextRunAt) {
			t.Fatalf("expected NextRunAt preserved on hard truncation, got %v", task.NextRunAt)
		}
	})

	t.Run("late_2xx_after_deadline_still_succeeds", func(t *testing.T) {
		// 请求在 DeadlineAt 前发出、返回时已越过 DeadlineAt：仍按实际响应结果记 SUCCEEDED。
		task := newTask(t, 6, now.Add(time.Minute))
		late := now.Add(2 * time.Minute)
		tr, err := task.RecordOutcome(domain.DeliveryResult{
			HTTPStatus: 200,
			ErrorKind:  domain.AttemptErrorNone,
		}, noJitter, late)
		if err != nil {
			t.Fatalf("RecordOutcome failed: %v", err)
		}
		if tr.NextStatus != domain.TaskStatusSucceeded || tr.LastError != "" || !tr.CircuitSuccess || tr.CircuitRetryable {
			t.Fatalf("expected SUCCEEDED for late 2xx, got %+v", tr)
		}
		if tr.CompletedAt == nil || !tr.CompletedAt.Equal(late) {
			t.Fatalf("expected CompletedAt = %v, got %v", late, tr.CompletedAt)
		}
	})

	t.Run("unexpected_http_status_dead_letters_without_retryable_circuit", func(t *testing.T) {
		task := newTask(t, 6, now.Add(time.Hour))
		tr, err := task.RecordOutcome(domain.DeliveryResult{
			HTTPStatus:   600,
			ErrorKind:    domain.AttemptErrorHTTPUnexpected,
			ErrorMessage: "HTTP 600 (unexpected status)",
		}, noJitter, now)
		if err != nil {
			t.Fatalf("RecordOutcome failed: %v", err)
		}
		if tr.NextStatus != domain.TaskStatusDeadLetter || tr.LastError != domain.DeadLetterReasonUnexpectedHTTPStatus {
			t.Fatalf("expected UNEXPECTED_HTTP_STATUS dead letter, got %+v", tr)
		}
		if tr.CircuitRetryable || tr.CompletedAt == nil {
			t.Fatalf("expected no CircuitRetryable and CompletedAt set, got %+v", tr)
		}
	})

	t.Run("invalid_backoff_policy_rejected", func(t *testing.T) {
		task := newTask(t, 6, now.Add(time.Hour))
		bad := domain.BackoffPolicy{Base: 500 * time.Millisecond, Multiplier: 0.5, Cap: time.Minute}
		if _, err := task.RecordOutcome(domain.DeliveryResult{ErrorKind: domain.AttemptErrorNetwork}, bad, now); !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for invalid backoff, got %v", err)
		}
	})
}

func TestTask_ReplayResetsLifecycleAndValidatesGuards(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	enabled, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "replay-orders",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	disabled := enabled
	disabled.ID = uuid.New()
	disabled.Enabled = false

	// 数小时前创建、历经一轮投递失败后进入 DEAD_LETTER 的任务。
	createdAt := now.Add(-6 * time.Hour)
	completedAt := now.Add(-30 * time.Minute)
	newDeadLetter := func() domain.Task {
		return domain.Task{
			ID:             uuid.New(),
			EndpointID:     enabled.ID,
			IdempotencyKey: "replay-1",
			Payload:        []byte(`{"k":1}`),
			PayloadSHA256:  domain.ComputePayloadSHA256([]byte(`{"k":1}`)),
			Headers:        map[string]string{"x-trace-id": "trace-9"},
			Status:         domain.TaskStatusDeadLetter,
			Attempt:        3,
			MaxAttempts:    6,
			NextRunAt:      completedAt,
			DeadlineAt:     createdAt.Add(time.Hour),
			LastError:      domain.DeadLetterReasonMaxAttemptsExhausted,
			ReplayCount:    0,
			CreatedAt:      createdAt,
			UpdatedAt:      completedAt,
			CompletedAt:    &completedAt,
		}
	}

	cases := []struct {
		name      string
		mutate    func(task *domain.Task)
		ep        domain.Endpoint
		window    time.Duration
		wantErr   error
		wantField string
	}{
		{
			name:   "success_resets_lifecycle_and_keeps_business_facts",
			ep:     enabled,
			window: 2 * time.Hour,
		},
		{
			name:    "pending_returns_not_replayable_before_disabled_check",
			mutate:  func(task *domain.Task) { task.Status = domain.TaskStatusPending },
			ep:      disabled,
			wantErr: domain.ErrTaskNotReplayable,
		},
		{
			name:    "retrying_returns_not_replayable",
			mutate:  func(task *domain.Task) { task.Status = domain.TaskStatusRetrying },
			ep:      disabled,
			wantErr: domain.ErrTaskNotReplayable,
		},
		{
			name:    "succeeded_returns_not_replayable",
			mutate:  func(task *domain.Task) { task.Status = domain.TaskStatusSucceeded },
			ep:      disabled,
			wantErr: domain.ErrTaskNotReplayable,
		},
		{
			name:    "cancelled_returns_not_replayable",
			mutate:  func(task *domain.Task) { task.Status = domain.TaskStatusCancelled },
			ep:      disabled,
			wantErr: domain.ErrTaskNotReplayable,
		},
		{
			name:    "disabled_endpoint_rejected",
			ep:      disabled,
			wantErr: domain.ErrEndpointDisabled,
		},
		{
			name:      "non_positive_default_window_rejected",
			ep:        enabled,
			window:    0,
			wantErr:   domain.ErrValidation,
			wantField: "default_window",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			task := newDeadLetter()
			if tc.mutate != nil {
				tc.mutate(&task)
			}
			statusBefore := task.Status
			if tc.window == 0 && tc.wantField == "" {
				tc.window = 2 * time.Hour
			}

			err := task.Replay(tc.ep, tc.window, now)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected %v, got %v", tc.wantErr, err)
				}
				if tc.wantField != "" {
					var valErr domain.ValidationError
					if !errors.As(err, &valErr) || valErr.Field != tc.wantField {
						t.Fatalf("expected ValidationError on %q, got %v", tc.wantField, err)
					}
				}
				if task.Status != statusBefore || task.Attempt != 3 || task.ReplayCount != 0 || task.NextRunAt.Equal(now) {
					t.Fatalf("rejected replay must not mutate task, got %+v", task)
				}
				return
			}
			if err != nil {
				t.Fatalf("Replay failed: %v", err)
			}

			if task.Status != domain.TaskStatusPending || task.Attempt != 0 || task.ReplayCount != 1 {
				t.Fatalf("unexpected replayed lifecycle fields: %+v", task)
			}
			if !task.NextRunAt.Equal(now) || !task.DeadlineAt.Equal(now.Add(tc.window)) || !task.UpdatedAt.Equal(now) {
				t.Fatalf("unexpected replayed schedule: next_run_at=%v deadline_at=%v updated_at=%v", task.NextRunAt, task.DeadlineAt, task.UpdatedAt)
			}
			if task.LastError != "" || task.CompletedAt != nil {
				t.Fatalf("expected last_error cleared and completed_at reset, got %+v", task)
			}
			if task.MaxAttempts != 6 || string(task.Payload) != `{"k":1}` || task.Headers["x-trace-id"] != "trace-9" || !task.CreatedAt.Equal(createdAt) {
				t.Fatalf("replay must keep MaxAttempts/Payload/Headers/CreatedAt, got %+v", task)
			}
		})
	}
}

func TestTask_ReplayedFirstRoundKeepsClockSkewTolerance(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      "replay-skew",
		TargetURL: "http://localhost:8081/webhook",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}

	createdAt := now.Add(-5 * time.Hour)
	completedAt := now.Add(-20 * time.Minute)
	task := domain.Task{
		ID:             uuid.New(),
		EndpointID:     ep.ID,
		IdempotencyKey: "replay-skew-1",
		Payload:        []byte(`{"k":1}`),
		Status:         domain.TaskStatusDeadLetter,
		Attempt:        2,
		MaxAttempts:    6,
		NextRunAt:      completedAt,
		DeadlineAt:     createdAt.Add(time.Hour),
		LastError:      domain.DeadLetterReasonDeadlineExceeded,
		CreatedAt:      createdAt,
		UpdatedAt:      completedAt,
		CompletedAt:    &completedAt,
	}
	if err := task.Replay(ep, 2*time.Hour, now); err != nil {
		t.Fatalf("Replay failed: %v", err)
	}

	// 重放后首轮 PENDING：Worker 时钟比 NextRunAt 慢 500ms（容差内）仍应立即投递。
	withinSkew, err := task.EvaluatePreDelivery(ep, now.Add(-500*time.Millisecond))
	if err != nil || !withinSkew.ShouldDeliver {
		t.Fatalf("expected replayed first round deliver within skew, got decision=%+v err=%v", withinSkew, err)
	}

	// 慢 1500ms 超出 1s 容差：判为 EarlyArrival 交回延迟池。
	beyondSkew, err := task.EvaluatePreDelivery(ep, now.Add(-1500*time.Millisecond))
	if err != nil || !beyondSkew.EarlyArrival {
		t.Fatalf("expected EarlyArrival beyond 1s tolerance, got decision=%+v err=%v", beyondSkew, err)
	}

	// 重放后进入第 1 次 RETRYING：退避排期任务必须严格按 NextRunAt 放行，提前 500ms 即拦截。
	retrying := task
	retrying.Status = domain.TaskStatusRetrying
	retrying.Attempt = 1
	retrying.NextRunAt = now.Add(5 * time.Second)
	retrying.UpdatedAt = now
	strictRetry, err := retrying.EvaluatePreDelivery(ep, retrying.NextRunAt.Add(-500*time.Millisecond))
	if err != nil || !strictRetry.EarlyArrival {
		t.Fatalf("expected RETRYING strict scheduling, got decision=%+v err=%v", strictRetry, err)
	}

	// 对账把重放后任务的 NextRunAt 向后对齐（NextRunAt > UpdatedAt）：同样回到严格排期范畴。
	aligned := task
	aligned.NextRunAt = now.Add(time.Minute)
	aligned.UpdatedAt = now
	strictAligned, err := aligned.EvaluatePreDelivery(ep, aligned.NextRunAt.Add(-500*time.Millisecond))
	if err != nil || !strictAligned.EarlyArrival {
		t.Fatalf("expected reconciled alignment strict scheduling, got decision=%+v err=%v", strictAligned, err)
	}
}

func TestDeadLetterReplayFilter_Validate(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	uuids := make([]uuid.UUID, domain.MaxDeadLetterReplayBatch+1)
	for i := range uuids {
		uuids[i] = uuid.New()
	}

	cases := []struct {
		name      string
		filter    domain.DeadLetterReplayFilter
		wantErr   bool
		wantField string
	}{
		{
			name:   "empty_condition_filter_passes",
			filter: domain.DeadLetterReplayFilter{},
		},
		{
			name:   "task_ids_within_bounds_passes",
			filter: domain.DeadLetterReplayFilter{TaskIDs: uuids[:1]},
		},
		{
			name:   "task_ids_at_batch_cap_passes",
			filter: domain.DeadLetterReplayFilter{TaskIDs: uuids[:domain.MaxDeadLetterReplayBatch]},
		},
		{
			name:      "empty_task_ids_rejected",
			filter:    domain.DeadLetterReplayFilter{TaskIDs: []uuid.UUID{}},
			wantErr:   true,
			wantField: "task_ids",
		},
		{
			name:      "oversized_task_ids_rejected",
			filter:    domain.DeadLetterReplayFilter{TaskIDs: uuids},
			wantErr:   true,
			wantField: "task_ids",
		},
		{
			name:   "from_without_to_passes",
			filter: domain.DeadLetterReplayFilter{From: ptrTime(now.Add(-time.Hour))},
		},
		{
			name:   "to_without_from_passes",
			filter: domain.DeadLetterReplayFilter{To: ptrTime(now)},
		},
		{
			name:   "closed_from_to_interval_passes",
			filter: domain.DeadLetterReplayFilter{From: ptrTime(now.Add(-time.Hour)), To: ptrTime(now)},
		},
		{
			name:      "from_after_to_rejected",
			filter:    domain.DeadLetterReplayFilter{From: ptrTime(now), To: ptrTime(now.Add(-time.Minute))},
			wantErr:   true,
			wantField: "from",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.filter.Validate()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var valErr domain.ValidationError
			if !errors.As(err, &valErr) || valErr.Field != tc.wantField {
				t.Fatalf("expected ValidationError on %q, got %v", tc.wantField, err)
			}
		})
	}
}

func ptrTime(ts time.Time) *time.Time {
	return &ts
}

// BenchmarkComputeRequestSHA256VsPayloadSHA256 量化入站意图指纹在任务创建热路径上的额外开销：
// RequestSHA256 直接复用已计算的 PayloadSHA256，大载荷只跑一次全文 SHA-256。
func BenchmarkComputeRequestSHA256VsPayloadSHA256(b *testing.B) {
	deliverAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	deadlineAt := deliverAt.Add(time.Hour)
	headers := map[string]string{"x-env": "prod", "x-trace-id": "trace-001"}
	for _, size := range []int{256, 4096, 65536} {
		payload := append([]byte(`{"k":"`), bytes.Repeat([]byte("a"), size)...)
		payload = append(payload, '"', '}')
		b.Run("payload_"+strconv.Itoa(size)+"_bytes", func(b *testing.B) {
			b.Run("payload_sha256_only", func(b *testing.B) {
				for b.Loop() {
					_ = domain.ComputePayloadSHA256(payload)
				}
			})
			b.Run("payload_plus_request_sha256", func(b *testing.B) {
				for b.Loop() {
					sha := domain.ComputePayloadSHA256(payload)
					_ = domain.ComputeRequestSHA256(sha, headers, 6, &deliverAt, &deadlineAt)
				}
			})
		})
	}
}
