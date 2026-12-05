package api_test

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/api"
	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
)

type replayListItemsResp struct {
	Items []taskResp `json:"items"`
}

type skippedDisabledResp struct {
	EndpointID   uuid.UUID `json:"endpoint_id"`
	Name         string    `json:"name"`
	SkippedCount int       `json:"skipped_count"`
}

type replayDeadLettersResp struct {
	ReplayedCount            int                   `json:"replayed_count"`
	TaskIDs                  []uuid.UUID           `json:"task_ids"`
	Truncated                bool                  `json:"truncated"`
	SkippedDisabledEndpoints []skippedDisabledResp `json:"skipped_disabled_endpoints"`
}

const replayTestWindow = 2 * time.Hour

type replayTestEnv struct {
	h         *api.Handler
	epStore   *fakeEndpointStore
	taskStore *fakeTaskStore
	now       time.Time
}

func newReplayTestEnv(t *testing.T) *replayTestEnv {
	t.Helper()

	now := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	epStore := &fakeEndpointStore{items: make(map[uuid.UUID]domain.Endpoint)}
	taskStore := newFakeTaskStore()
	taskStore.endpoints = epStore

	h, err := api.NewHandler(zap.NewNop(), epStore, taskStore, newFakeLocker(), &fakeDelayedCanceller{}, nil, api.HandlerConfig{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	return &replayTestEnv{h: h, epStore: epStore, taskStore: taskStore, now: now}
}

func (e *replayTestEnv) newEndpoint(t *testing.T, name string, enabled bool) domain.Endpoint {
	t.Helper()
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:      name,
		TargetURL: "http://localhost:8081/webhook",
	}, e.now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	ep.Enabled = enabled
	e.epStore.items[ep.ID] = ep
	return ep
}

// newDeadLetter 构造一条已完成于 completedAt 的 DEAD_LETTER 任务并写入 fake 存储。
func (e *replayTestEnv) newDeadLetter(t *testing.T, ep domain.Endpoint, key string, completedAt time.Time) domain.Task {
	t.Helper()
	task := domain.Task{
		ID:             uuid.New(),
		EndpointID:     ep.ID,
		IdempotencyKey: key,
		Payload:        []byte(`{"k":1}`),
		PayloadSHA256:  domain.ComputePayloadSHA256([]byte(`{"k":1}`)),
		Status:         domain.TaskStatusDeadLetter,
		Attempt:        2,
		MaxAttempts:    6,
		NextRunAt:      completedAt,
		DeadlineAt:     completedAt,
		LastError:      domain.DeadLetterReasonMaxAttemptsExhausted,
		CreatedAt:      completedAt.Add(-time.Hour),
		UpdatedAt:      completedAt,
		CompletedAt:    &completedAt,
	}
	e.taskStore.byID[task.ID] = task
	return task
}

func (e *replayTestEnv) doJSON(t *testing.T, method, target string, body []byte) (*httptest.ResponseRecorder, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequestWithContext(t.Context(), method, target, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec, rec.Body.Bytes()
}

func (e *replayTestEnv) doRawQuery(t *testing.T, target, rawQuery string) (*httptest.ResponseRecorder, []byte) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
	req.URL.RawQuery = rawQuery
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec, rec.Body.Bytes()
}

func assertErrCode(t *testing.T, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	var env errorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Error.Code != wantCode {
		t.Fatalf("expected error code %s, got %+v", wantCode, env)
	}
}

func TestHandler_ListTasksQueryValidation(t *testing.T) {
	e := newReplayTestEnv(t)
	ep := e.newEndpoint(t, "list-orders", true)

	// 真实 SQL 过滤/排序/截断语义由 internal/infra/pg/task_read_repo_test.go 覆盖；
	// 这里只验证 Query 解析校验、传入 Port 的 TaskListFilter 精确匹配与响应序列化。
	statuses := []domain.TaskStatus{
		domain.TaskStatusPending,
		domain.TaskStatusRetrying,
		domain.TaskStatusSucceeded,
		domain.TaskStatusDeadLetter,
		domain.TaskStatusCancelled,
	}

	t.Run("default_limit_and_preset_result_serialization", func(t *testing.T) {
		base := e.now.Add(-time.Hour)
		preset := domain.Task{
			ID:             uuid.New(),
			EndpointID:     ep.ID,
			IdempotencyKey: "list-preset-1",
			Status:         domain.TaskStatusSucceeded,
			Attempt:        2,
			ReplayCount:    1,
			MaxAttempts:    6,
			NextRunAt:      base,
			DeadlineAt:     base.Add(time.Hour),
			CreatedAt:      base,
			UpdatedAt:      base,
		}
		e.taskStore.listTasksResult = []domain.Task{preset}

		rec, body := e.doJSON(t, http.MethodGet, "/v1/tasks", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, body)
		}
		if e.taskStore.lastListFilter.Limit != domain.DefaultTaskListLimit {
			t.Fatalf("expected default limit %d, got %d", domain.DefaultTaskListLimit, e.taskStore.lastListFilter.Limit)
		}
		if e.taskStore.lastListFilter.EndpointID != nil || e.taskStore.lastListFilter.Status != nil {
			t.Fatalf("expected nil filters, got %+v", e.taskStore.lastListFilter)
		}
		var out replayListItemsResp
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode list response: %v", err)
		}
		if len(out.Items) != 1 || out.Items[0].ID != preset.ID || out.Items[0].Status != string(domain.TaskStatusSucceeded) {
			t.Fatalf("expected preset task serialized as-is, got %+v", out.Items)
		}
	})

	t.Run("empty_result_serializes_empty_items_array", func(t *testing.T) {
		e.taskStore.listTasksResult = nil
		rec, body := e.doJSON(t, http.MethodGet, "/v1/tasks", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, body)
		}
		if !strings.Contains(string(body), `"items":[]`) {
			t.Fatalf("expected empty items encoded as [], got %s", body)
		}
	})

	t.Run("limit_boundaries", func(t *testing.T) {
		for _, raw := range []string{"1", "200", "%205"} {
			rec, _ := e.doRawQuery(t, "/v1/tasks", "limit="+raw)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for limit=%s, got %d", raw, rec.Code)
			}
		}
		for _, raw := range []string{"0", "201", "abc", "-1"} {
			rec, body := e.doRawQuery(t, "/v1/tasks", "limit="+raw)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for limit=%s, got %d", raw, rec.Code)
			}
			assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")
		}
	})

	t.Run("status_filter_passes_each_state_to_store", func(t *testing.T) {
		for _, status := range statuses {
			rec, _ := e.doRawQuery(t, "/v1/tasks", "status="+string(status))
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for status=%s, got %d", status, rec.Code)
			}
			got := e.taskStore.lastListFilter.Status
			if got == nil || *got != status {
				t.Fatalf("expected status filter %s passed to store, got %+v", status, got)
			}
		}
	})

	t.Run("invalid_status_rejected", func(t *testing.T) {
		for _, raw := range []string{"status=BOGUS", "status="} {
			rec, body := e.doRawQuery(t, "/v1/tasks", raw)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for %s, got %d", raw, rec.Code)
			}
			assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")
		}
	})

	t.Run("endpoint_id_filter_passes_through", func(t *testing.T) {
		rec, _ := e.doRawQuery(t, "/v1/tasks", "endpoint_id="+ep.ID.String())
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if e.taskStore.lastListFilter.EndpointID == nil || *e.taskStore.lastListFilter.EndpointID != ep.ID {
			t.Fatalf("expected endpoint filter %s passed to store, got %+v", ep.ID, e.taskStore.lastListFilter.EndpointID)
		}
	})

	t.Run("invalid_endpoint_id_rejected", func(t *testing.T) {
		for _, raw := range []string{"endpoint_id=not-a-uuid", "endpoint_id=", "endpoint_id=%20"} {
			rec, body := e.doRawQuery(t, "/v1/tasks", raw)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for %s, got %d", raw, rec.Code)
			}
			assertErrCode(t, body, http.StatusBadRequest, "INVALID_ENDPOINT_ID")
		}
	})

	t.Run("combined_filters_pass_through", func(t *testing.T) {
		target := "/v1/tasks?endpoint_id=" + ep.ID.String() + "&status=DEAD_LETTER&limit=100"
		rec, _ := e.doJSON(t, http.MethodGet, target, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		got := e.taskStore.lastListFilter
		if got.EndpointID == nil || *got.EndpointID != ep.ID || got.Status == nil || *got.Status != domain.TaskStatusDeadLetter || got.Limit != 100 {
			t.Fatalf("unexpected decoded filter: %+v", got)
		}
	})

	t.Run("malformed_query_strings_rejected", func(t *testing.T) {
		for _, raw := range []string{
			"limit=1&limit=2",
			"unknown=1",
			"status=DEAD_LETTER&extra=x",
			"a=1;b=2",
			"x=%ZZ",
			"limit",
		} {
			rec, body := e.doRawQuery(t, "/v1/tasks", raw)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for raw query %q, got %d", raw, rec.Code)
			}
			assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")
		}
	})

	// 参数校验顺序确定性：未知/重复参数先于键值解析返回 VALIDATION_ERROR；
	// 已知键按 endpoint_id -> status -> limit 固定顺序解析，同类非法值返回稳定错误码。
	t.Run("mixed_bad_params_return_deterministic_errors", func(t *testing.T) {
		validationCases := []string{
			"endpoint_id=bad&unknown=1",
			"unknown=1&endpoint_id=bad",
			"endpoint_id=bad&endpoint_id=worse",
			"limit=0&unknown=1",
		}
		for _, raw := range validationCases {
			for range 5 {
				rec, body := e.doRawQuery(t, "/v1/tasks", raw)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("expected 400 for raw query %q, got %d", raw, rec.Code)
				}
				assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")
			}
		}

		knownKeyCases := []struct {
			rawQuery string
			wantCode string
		}{
			{rawQuery: "limit=0&endpoint_id=bad", wantCode: "INVALID_ENDPOINT_ID"},
			{rawQuery: "status=BOGUS&limit=0", wantCode: "VALIDATION_ERROR"},
			{rawQuery: "limit=0&status=BOGUS", wantCode: "VALIDATION_ERROR"},
		}
		for _, tc := range knownKeyCases {
			for range 5 {
				rec, body := e.doRawQuery(t, "/v1/tasks", tc.rawQuery)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("expected 400 for raw query %q, got %d", tc.rawQuery, rec.Code)
				}
				assertErrCode(t, body, http.StatusBadRequest, tc.wantCode)
			}
		}
	})
}

func TestHandler_ReplayTaskRoute(t *testing.T) {
	e := newReplayTestEnv(t)
	enabled := e.newEndpoint(t, "replay-enabled", true)
	disabled := e.newEndpoint(t, "replay-disabled", false)

	dlTask := e.newDeadLetter(t, enabled, "replay-ok-1", e.now.Add(-time.Minute))
	dlDisabledTask := e.newDeadLetter(t, disabled, "replay-disabled-1", e.now.Add(-2*time.Minute))

	// 一条正常 PENDING 任务：即使目标端点被禁用，非死信判定也优先于禁用检查。
	pending := domain.Task{
		ID:             uuid.New(),
		EndpointID:     disabled.ID,
		IdempotencyKey: "replay-pending-1",
		Status:         domain.TaskStatusPending,
		MaxAttempts:    6,
		NextRunAt:      e.now,
		DeadlineAt:     e.now.Add(time.Hour),
		CreatedAt:      e.now,
		UpdatedAt:      e.now,
	}
	e.taskStore.byID[pending.ID] = pending

	t.Run("invalid_task_id_rejected", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/tasks/not-a-uuid/replay", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_TASK_ID")
	})

	t.Run("missing_task_returns_404", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/tasks/"+uuid.New().String()+"/replay", nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusNotFound, "TASK_NOT_FOUND")
	})

	t.Run("non_dead_letter_precedes_disabled_endpoint_with_409", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/tasks/"+pending.ID.String()+"/replay", nil)
		if rec.Code != http.StatusConflict {
			t.Fatalf("expected 409 for pending task, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusConflict, "TASK_NOT_REPLAYABLE")
	})

	t.Run("disabled_endpoint_returns_400", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/tasks/"+dlDisabledTask.ID.String()+"/replay", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "ENDPOINT_DISABLED")
	})

	t.Run("success_returns_202_resets_lifecycle_and_binds_task_id", func(t *testing.T) {
		// 携带任意请求体：重放入口不读取请求内容。
		rec, body := e.doJSON(t, http.MethodPost, "/v1/tasks/"+dlTask.ID.String()+"/replay", []byte(`{"ignored":true}`))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d: %s", rec.Code, body)
		}
		var out taskResp
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if out.Status != string(domain.TaskStatusPending) || out.Attempt != 0 || out.ReplayCount != 1 {
			t.Fatalf("unexpected replayed task response: %+v", out)
		}
		if !out.DeadlineAt.Equal(e.now.Add(replayTestWindow)) || !out.NextRunAt.Equal(e.now) || out.LastError != "" {
			t.Fatalf("unexpected replayed schedule: %+v", out)
		}
		if !e.taskStore.lastCtxHasTask || e.taskStore.lastCtxTaskID != dlTask.ID {
			t.Fatalf("expected task_id bound to replay ctx, has=%v got=%s", e.taskStore.lastCtxHasTask, e.taskStore.lastCtxTaskID)
		}
		if got := e.taskStore.byID[dlTask.ID]; got.Status != domain.TaskStatusPending || got.CompletedAt != nil {
			t.Fatalf("unexpected replayed stored task: %+v", got)
		}
		if len(e.taskStore.outbox) != 1 || e.taskStore.outbox[0] != dlTask.ID {
			t.Fatalf("expected 1 outbox entry for replayed task, got %v", e.taskStore.outbox)
		}

		// 重复重放已重置为 PENDING 的任务：非死信判定返回 409。
		rec, body = e.doJSON(t, http.MethodPost, "/v1/tasks/"+dlTask.ID.String()+"/replay", nil)
		if rec.Code != http.StatusConflict {
			t.Fatalf("expected 409 replaying non-dead-letter task, got %d: %s", rec.Code, body)
		}
	})
}

func TestHandler_ReplayDeadLettersRoute(t *testing.T) {
	// 各子用例独立构造环境，避免前序重放改变后续断言的初始状态。
	// 批量重放的真实 SQL 筛选、排序、禁用端点跳过与 FOR UPDATE SKIP LOCKED 语义
	// 由 internal/infra/pg/task_replay_repo_test.go 覆盖；这里用预置结果/错误 Stub
	// 验证 Body 解析校验、传入 Port 的 DeadLetterReplayFilter 精确匹配与响应/错误映射。
	newEnvWithDeadLetters := func(t *testing.T) (*replayTestEnv, domain.Endpoint, domain.Endpoint, domain.Task, domain.Task, domain.Task) {
		t.Helper()
		e := newReplayTestEnv(t)
		enabled := e.newEndpoint(t, "batch-enabled", true)
		disabled := e.newEndpoint(t, "batch-disabled", false)
		dlEnabled1 := e.newDeadLetter(t, enabled, "batch-ok-1", e.now.Add(-3*time.Minute))
		dlEnabled2 := e.newDeadLetter(t, enabled, "batch-ok-2", e.now.Add(-2*time.Minute))
		dlDisabled := e.newDeadLetter(t, disabled, "batch-skip-1", e.now.Add(-time.Minute))
		return e, enabled, disabled, dlEnabled1, dlEnabled2, dlDisabled
	}

	t.Run("empty_body_equivalent_to_empty_object", func(t *testing.T) {
		// 全新环境无任何死信：空体、空白体与 {} 均等价返回空结果。
		e := newReplayTestEnv(t)
		e.taskStore.replayDeadResult = domain.DeadLetterReplayResult{
			TaskIDs:                  []uuid.UUID{},
			SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{},
		}
		for _, body := range [][]byte{nil, []byte("{}"), []byte("   \n\t ")} {
			rec, raw := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", body)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for body %q, got %d: %s", body, rec.Code, raw)
			}
			var out replayDeadLettersResp
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatalf("decode replay response: %v", err)
			}
			if out.ReplayedCount != 0 || out.Truncated || len(out.TaskIDs) != 0 || len(out.SkippedDisabledEndpoints) != 0 {
				t.Fatalf("expected empty replay result, got %+v", out)
			}
			// 空结果必须序列化为 [] 而非 null。
			if !strings.Contains(string(raw), `"task_ids":[]`) || !strings.Contains(string(raw), `"skipped_disabled_endpoints":[]`) {
				t.Fatalf("expected empty arrays encoded as [], got %s", raw)
			}
		}
		// 边界按缺省窗口与自身时钟调用 Port。
		if e.taskStore.lastReplayWindow != config.DefaultTaskWindow {
			t.Fatalf("expected default task window %v passed to store, got %v", config.DefaultTaskWindow, e.taskStore.lastReplayWindow)
		}
		if !e.taskStore.lastReplayNow.Equal(e.now) {
			t.Fatalf("expected handler clock %v passed to store, got %v", e.now, e.taskStore.lastReplayNow)
		}

		// 顶层字面量 null 不是对象：必须拒绝而非静默当成 {}。
		for _, body := range [][]byte{[]byte("null"), []byte("  null  "), []byte(`["x"]`), []byte(`"ok"`)} {
			rec, raw := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for non-object body %q, got %d", body, rec.Code)
			}
			assertErrCode(t, raw, http.StatusBadRequest, "INVALID_JSON")
		}
	})

	t.Run("empty_body_and_object_behave_identically_with_dead_letters", func(t *testing.T) {
		e, _, _, dlEnabled1, dlEnabled2, _ := newEnvWithDeadLetters(t)
		e.taskStore.replayDeadResult = domain.DeadLetterReplayResult{
			TaskIDs:                  []uuid.UUID{dlEnabled1.ID, dlEnabled2.ID},
			SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{},
		}

		var bodies [][]byte
		recNil, rawNil := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", nil)
		bodies = append(bodies, rawNil)
		recObj, rawObj := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte("{}"))
		bodies = append(bodies, rawObj)
		for _, rec := range []*httptest.ResponseRecorder{recNil, recObj} {
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for empty body variants, got %d", rec.Code)
			}
		}
		if !bytes.Equal(bodies[0], bodies[1]) {
			t.Fatalf("expected nil body and {} to behave identically, got %s vs %s", bodies[0], bodies[1])
		}
		var out replayDeadLettersResp
		if err := json.Unmarshal(rawNil, &out); err != nil {
			t.Fatalf("decode nil body response: %v", err)
		}
		if out.ReplayedCount != 2 || out.TaskIDs[0] != dlEnabled1.ID || out.TaskIDs[1] != dlEnabled2.ID {
			t.Fatalf("unexpected replay result: %+v", out)
		}
	})

	t.Run("task_ids_mode_passes_selected_ids_and_serializes_skipped_summary", func(t *testing.T) {
		e, _, disabled, dlEnabled1, _, dlDisabled := newEnvWithDeadLetters(t)
		e.taskStore.replayDeadResult = domain.DeadLetterReplayResult{
			TaskIDs: []uuid.UUID{dlEnabled1.ID},
			SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{{
				EndpointID:   disabled.ID,
				Name:         "batch-disabled",
				SkippedCount: 1,
			}},
		}
		body := []byte(`{"task_ids":["` + dlDisabled.ID.String() + `","` + dlEnabled1.ID.String() + `"]}`)
		rec, raw := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", body)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, raw)
		}
		gotFilter := e.taskStore.lastReplayFilter
		if len(gotFilter.TaskIDs) != 2 || gotFilter.TaskIDs[0] != dlDisabled.ID || gotFilter.TaskIDs[1] != dlEnabled1.ID {
			t.Fatalf("expected parsed task_ids passed to store in order, got %+v", gotFilter.TaskIDs)
		}
		if gotFilter.EndpointID != nil || gotFilter.From != nil || gotFilter.To != nil {
			t.Fatalf("expected task_ids mode to stay mutually exclusive, got %+v", gotFilter)
		}
		var out replayDeadLettersResp
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if out.ReplayedCount != 1 || len(out.TaskIDs) != 1 || out.TaskIDs[0] != dlEnabled1.ID {
			t.Fatalf("expected only enabled dead letter replayed, got %+v", out)
		}
		if len(out.SkippedDisabledEndpoints) != 1 {
			t.Fatalf("expected 1 skipped endpoint summary, got %+v", out)
		}
		skipped := out.SkippedDisabledEndpoints[0]
		if skipped.EndpointID != disabled.ID || skipped.Name != "batch-disabled" || skipped.SkippedCount != 1 {
			t.Fatalf("unexpected skipped summary: %+v", skipped)
		}
		if out.Truncated {
			t.Fatalf("task_ids mode must never report truncated, got %+v", out)
		}
	})

	t.Run("task_ids_mode_mutual_exclusion_and_bounds", func(t *testing.T) {
		e, enabled, _, dlEnabled1, dlEnabled2, _ := newEnvWithDeadLetters(t)
		cases := []struct {
			name string
			body string
			code string
		}{
			{name: "with_endpoint_id", body: `{"endpoint_id":"` + enabled.ID.String() + `","task_ids":["` + dlEnabled1.ID.String() + `"]}`, code: "VALIDATION_ERROR"},
			{name: "with_from", body: `{"from":"` + e.now.Format(time.RFC3339) + `","task_ids":["` + dlEnabled1.ID.String() + `"]}`, code: "VALIDATION_ERROR"},
			{name: "with_to", body: `{"to":"` + e.now.Format(time.RFC3339) + `","task_ids":["` + dlEnabled1.ID.String() + `"]}`, code: "VALIDATION_ERROR"},
			{name: "empty_task_ids", body: `{"task_ids":[]}`, code: "VALIDATION_ERROR"},
			{name: "invalid_uuid", body: `{"task_ids":["not-a-uuid"]}`, code: "INVALID_TASK_ID"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(tc.body))
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("expected 400, got %d: %s", rec.Code, body)
				}
				assertErrCode(t, body, http.StatusBadRequest, tc.code)
			})
		}

		// 超过 500 个 task_ids：构造 501 个合法 UUID。
		var sb strings.Builder
		sb.WriteString(`{"task_ids":[`)
		for i := range 501 {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString(`"` + uuid.NewString() + `"`)
		}
		sb.WriteString(`]}`)
		rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(sb.String()))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for 501 task_ids, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")

		// null task_ids 等价条件模式：正常返回 200。
		rec, _ = e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"task_ids":null}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for null task_ids, got %d", rec.Code)
		}

		// 大小写等价重复 UUID：解析后同一 uuid.UUID 视为重复。
		dupLower := `"` + dlEnabled2.ID.String() + `"`
		dupUpper := `"` + strings.ToUpper(dlEnabled2.ID.String()) + `"`
		rec, body = e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"task_ids":[`+dupLower+`,`+dupUpper+`]}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for case-equivalent duplicate, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")
	})

	t.Run("condition_mode_validations", func(t *testing.T) {
		e, _, _, _, _, _ := newEnvWithDeadLetters(t)
		rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"from":"`+e.now.Format(time.RFC3339)+`","to":"`+e.now.Add(-time.Minute).Format(time.RFC3339)+`"}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for from after to, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusBadRequest, "VALIDATION_ERROR")

		rec, body = e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"endpoint_id":"not-a-uuid"}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for invalid endpoint_id, got %d", rec.Code)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_ENDPOINT_ID")
	})

	t.Run("condition_mode_endpoint_not_found_and_disabled", func(t *testing.T) {
		// 端点存在性与启用状态由存储层裁决，领域错误经边界映射为 404/400。
		e := newReplayTestEnv(t)
		e.taskStore.replayDeadErr = domain.ErrEndpointNotFound
		rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"endpoint_id":"`+uuid.New().String()+`"}`))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for missing endpoint, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusNotFound, "ENDPOINT_NOT_FOUND")

		e.taskStore.replayDeadErr = domain.ErrEndpointDisabled
		rec, body = e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"endpoint_id":"`+uuid.New().String()+`"}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for disabled endpoint, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "ENDPOINT_DISABLED")
	})

	t.Run("global_mode_serializes_store_result_and_skipped_summary", func(t *testing.T) {
		e, _, disabled, dlEnabled1, dlEnabled2, _ := newEnvWithDeadLetters(t)
		e.taskStore.replayDeadResult = domain.DeadLetterReplayResult{
			TaskIDs: []uuid.UUID{dlEnabled1.ID, dlEnabled2.ID},
			SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{{
				EndpointID:   disabled.ID,
				Name:         "batch-disabled",
				SkippedCount: 2,
			}},
		}
		rec, raw := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, raw)
		}
		var out replayDeadLettersResp
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if out.ReplayedCount != 2 || out.Truncated {
			t.Fatalf("expected 2 replayed without truncation, got %+v", out)
		}
		// 响应按存储层给出的顺序原样回放 task_ids。
		if out.TaskIDs[0] != dlEnabled1.ID || out.TaskIDs[1] != dlEnabled2.ID {
			t.Fatalf("expected store-provided replay order preserved, got %v", out.TaskIDs)
		}
		if len(out.SkippedDisabledEndpoints) != 1 || out.SkippedDisabledEndpoints[0].SkippedCount != 2 {
			t.Fatalf("expected disabled endpoint %s with 2 skipped dead letters, got %+v", disabled.ID, out.SkippedDisabledEndpoints)
		}
	})

	t.Run("truncated_flag_from_store_passes_through", func(t *testing.T) {
		e, _, _, _, _, _ := newEnvWithDeadLetters(t)
		e.taskStore.replayDeadResult = domain.DeadLetterReplayResult{
			TaskIDs:                  []uuid.UUID{},
			Truncated:                true,
			SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{},
		}
		from := e.now.Add(-4 * time.Minute)
		rec, raw := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"from":"`+from.Format(time.RFC3339)+`"}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, raw)
		}
		if e.taskStore.lastReplayFilter.From == nil || !e.taskStore.lastReplayFilter.From.Equal(from) {
			t.Fatalf("expected from filter %v passed to store, got %+v", from, e.taskStore.lastReplayFilter.From)
		}
		var out replayDeadLettersResp
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if !out.Truncated {
			t.Fatalf("expected truncated=true, got %+v", out)
		}
		// 截断时按契约不返回禁用汇总，且空数组仍编码为 []。
		if len(out.SkippedDisabledEndpoints) != 0 || !strings.Contains(string(raw), `"skipped_disabled_endpoints":[]`) {
			t.Fatalf("expected empty skipped summary on truncation, got %s", raw)
		}
	})
}

func TestHandler_ReplayRoutesRejectUnknownJSONMembers(t *testing.T) {
	e := newReplayTestEnv(t)

	t.Run("top_level_null_body_rejected_on_strict_routes", func(t *testing.T) {
		// PATCH：解码在读取端点与 ApplyUpdate 之前失败，不得推进 updated_at。
		ep := e.newEndpoint(t, "null-guard", true)
		updatedAtBefore := e.epStore.items[ep.ID].UpdatedAt
		rec, body := e.doJSON(t, http.MethodPatch, "/v1/endpoints/"+ep.ID.String(), []byte("null"))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for PATCH null body, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")
		if !e.epStore.items[ep.ID].UpdatedAt.Equal(updatedAtBefore) {
			t.Fatalf("rejected PATCH must not advance updated_at, got %v want %v", e.epStore.items[ep.ID].UpdatedAt, updatedAtBefore)
		}

		// POST /v1/endpoints 与 POST /v1/tasks 传 null 同样在解码阶段返回 400 INVALID_JSON。
		rec, body = e.doJSON(t, http.MethodPost, "/v1/endpoints", []byte("null"))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for POST /v1/endpoints null body, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")

		rec, body = e.doJSON(t, http.MethodPost, "/v1/tasks", []byte("null"))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for POST /v1/tasks null body, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")

		// dlq 空白体仍等价于 {}，仅顶层非对象字面量才拒绝。
		rec, _ = e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte("   \t "))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for blank dlq body, got %d", rec.Code)
		}
	})

	t.Run("endpoint_create_unknown_member", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/endpoints", []byte(`{"name":"ep","target_url":"http://localhost:8081/webhook","unknown_field":1}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")
	})

	t.Run("dlq_replay_removed_limit_member", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"limit":10}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")
	})

	t.Run("dlq_replay_misspelled_task_id_member", func(t *testing.T) {
		rec, body := e.doJSON(t, http.MethodPost, "/v1/dlq/replay", []byte(`{"task_id":"`+uuid.NewString()+`"}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, body)
		}
		assertErrCode(t, body, http.StatusBadRequest, "INVALID_JSON")
	})
}
