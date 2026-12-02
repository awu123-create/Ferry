package integration_test

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

type replayDeadLettersIntegrationResp struct {
	ReplayedCount            int         `json:"replayed_count"`
	TaskIDs                  []uuid.UUID `json:"task_ids"`
	Truncated                bool        `json:"truncated"`
	SkippedDisabledEndpoints []struct {
		EndpointID   uuid.UUID `json:"endpoint_id"`
		Name         string    `json:"name"`
		SkippedCount int       `json:"skipped_count"`
	} `json:"skipped_disabled_endpoints"`
}

// TestDeadLetterReplayIntegration 在真实 PG + Kafka + Redis 容器中验证死信重放全链路：
// 死信检索、单条重放的状态/端点守卫与审计保留、以及全局批量重放的禁用端点汇总。
func TestDeadLetterReplayIntegration(t *testing.T) {
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("bad request"))
		}
	}))
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	h.relayRunner.start()
	h.forwarderRunner.start()
	h.workerRunner.start()

	createTask := func(t *testing.T, endpointID, key string) taskResp {
		t.Helper()
		code, body := h.doJSON(http.MethodPost, "/v1/tasks",
			[]byte(`{"endpoint_id":"`+endpointID+`","payload":{"k":1}}`),
			map[string]string{"Idempotency-Key": key},
		)
		if code != http.StatusAccepted {
			t.Fatalf("create task expected 202, got %d: %s", code, body)
		}
		var tr taskResp
		if err := json.Unmarshal(body, &tr); err != nil {
			t.Fatalf("decode task response: %v", err)
		}
		return tr
	}

	patchEndpoint := func(t *testing.T, endpointID string, patch []byte) {
		t.Helper()
		code, body := h.doJSON(http.MethodPatch, "/v1/endpoints/"+endpointID, patch, nil)
		if code != http.StatusOK {
			t.Fatalf("patch endpoint expected 200, got %d: %s", code, body)
		}
	}

	waitForStatus := func(t *testing.T, id uuid.UUID, status domain.TaskStatus) taskResp {
		t.Helper()
		waitUntil(t, defaultIntegrationWaitTime, "task "+id.String()+" to reach "+string(status), func() bool {
			return h.getTask(id).Status == string(status)
		})
		return h.getTask(id)
	}

	t.Run("dlq_listing_and_single_replay_guards_then_success", func(t *testing.T) {
		ep := h.createEndpoint("dlq-single", downstream.URL+"/bad400", "", 5000)

		// ① 下游持续返回 400：任务进入 DEAD_LETTER，控制面死信列表可检索到它。
		task := createTask(t, ep.ID.String(), "dlq-single-1")
		dl := waitForStatus(t, task.ID, domain.TaskStatusDeadLetter)
		if dl.LastError != domain.DeadLetterReasonNonRetryable4xx {
			t.Fatalf("expected NON_RETRYABLE_4XX last_error, got %+v", dl)
		}

		var listed bool
		for _, item := range h.listTasks("status=DEAD_LETTER&limit=200") {
			if item.ID == task.ID {
				listed = true
			}
		}
		if !listed {
			t.Fatalf("expected dead letter %s listed under status=DEAD_LETTER", task.ID)
		}

		// ② 禁用端点后单条重放返回 400 ENDPOINT_DISABLED。
		patchEndpoint(t, ep.ID.String(), []byte(`{"enabled":false}`))
		code, body := h.doJSON(http.MethodPost, "/v1/tasks/"+task.ID.String()+"/replay", nil, nil)
		if code != http.StatusBadRequest {
			t.Fatalf("expected 400 ENDPOINT_DISABLED replaying on disabled endpoint, got %d: %s", code, body)
		}

		// 正常（非死信）任务即使端点被禁用也优先返回 409 TASK_NOT_REPLAYABLE。
		normalEp := h.createEndpoint("dlq-normal", downstream.URL+"/ok", "", 5000)
		normal := createTask(t, normalEp.ID.String(), "dlq-single-normal")
		waitForStatus(t, normal.ID, domain.TaskStatusSucceeded)
		code, body = h.doJSON(http.MethodPost, "/v1/tasks/"+normal.ID.String()+"/replay", nil, nil)
		if code != http.StatusConflict {
			t.Fatalf("expected 409 TASK_NOT_REPLAYABLE for non-dead-letter task, got %d: %s", code, body)
		}

		// 重新启用并把目标切回 200 后，单条重放 202 Accepted 并最终送达 SUCCEEDED。
		patchEndpoint(t, ep.ID.String(), []byte(`{"enabled":true,"target_url":"`+downstream.URL+`/ok"}`))
		code, body = h.doJSON(http.MethodPost, "/v1/tasks/"+task.ID.String()+"/replay", nil, nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted on replay, got %d: %s", code, body)
		}
		var accepted taskResp
		if err := json.Unmarshal(body, &accepted); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if accepted.Status != string(domain.TaskStatusPending) || accepted.ReplayCount != 1 || accepted.Attempt != 0 {
			t.Fatalf("unexpected replayed task snapshot: %+v", accepted)
		}

		final := waitForStatus(t, task.ID, domain.TaskStatusSucceeded)
		if final.ReplayCount != 1 {
			t.Fatalf("expected replay_count == 1 after replay delivery, got %+v", final)
		}

		// 审计流水保留旧轮次（replay_count=0, attempt_no=1, HTTP 400）与新轮次（replay_count=1, attempt_no=1）。
		attempts := h.listAttempts(task.ID)
		if len(attempts) != 2 {
			t.Fatalf("expected 2 delivery attempts across rounds, got %+v", attempts)
		}
		oldRound, newRound := attempts[0], attempts[1]
		if oldRound.ReplayCount != 0 || oldRound.AttemptNo != 1 || oldRound.HTTPStatus != http.StatusBadRequest {
			t.Fatalf("unexpected old round attempt: %+v", oldRound)
		}
		if newRound.ReplayCount != 1 || newRound.AttemptNo != 1 || newRound.HTTPStatus != http.StatusOK {
			t.Fatalf("unexpected new round attempt: %+v", newRound)
		}
	})

	t.Run("global_batch_replay_skips_disabled_endpoints", func(t *testing.T) {
		// 启用端点死信：先打挂进死信，再切回 200 供批量重放送达。
		epOK := h.createEndpoint("dlq-batch-ok", downstream.URL+"/bad400", "", 5000)
		okTasks := []taskResp{
			createTask(t, epOK.ID.String(), "dlq-batch-ok-1"),
			createTask(t, epOK.ID.String(), "dlq-batch-ok-2"),
		}
		for _, task := range okTasks {
			waitForStatus(t, task.ID, domain.TaskStatusDeadLetter)
		}

		// 禁用端点死信：批量重放必须跳过并准确汇总。
		epDisabled := h.createEndpoint("dlq-batch-disabled", downstream.URL+"/bad400", "", 5000)
		disabledTasks := []taskResp{
			createTask(t, epDisabled.ID.String(), "dlq-batch-disabled-1"),
			createTask(t, epDisabled.ID.String(), "dlq-batch-disabled-2"),
			createTask(t, epDisabled.ID.String(), "dlq-batch-disabled-3"),
		}
		for _, task := range disabledTasks {
			waitForStatus(t, task.ID, domain.TaskStatusDeadLetter)
		}
		patchEndpoint(t, epDisabled.ID.String(), []byte(`{"enabled":false}`))

		patchEndpoint(t, epOK.ID.String(), []byte(`{"target_url":"`+downstream.URL+`/ok"}`))

		code, body := h.doJSON(http.MethodPost, "/v1/dlq/replay", []byte(`{}`), nil)
		if code != http.StatusOK {
			t.Fatalf("expected 200 OK from global dlq replay, got %d: %s", code, body)
		}
		var res replayDeadLettersIntegrationResp
		if err := json.Unmarshal(body, &res); err != nil {
			t.Fatalf("decode dlq replay response: %v", err)
		}
		if res.ReplayedCount != 2 || res.Truncated {
			t.Fatalf("expected 2 replayed without truncation, got %+v", res)
		}
		wantIDs := map[uuid.UUID]struct{}{okTasks[0].ID: {}, okTasks[1].ID: {}}
		for _, id := range res.TaskIDs {
			if _, ok := wantIDs[id]; !ok {
				t.Fatalf("unexpected replayed task %s, want only %+v", id, wantIDs)
			}
			delete(wantIDs, id)
		}
		if len(wantIDs) != 0 {
			t.Fatalf("expected both enabled-endpoint dead letters replayed, missing %+v", wantIDs)
		}

		if len(res.SkippedDisabledEndpoints) != 1 {
			t.Fatalf("expected exactly 1 skipped disabled endpoint summary, got %+v", res.SkippedDisabledEndpoints)
		}
		skipped := res.SkippedDisabledEndpoints[0]
		if skipped.EndpointID != epDisabled.ID || skipped.Name != "dlq-batch-disabled" || skipped.SkippedCount != 3 {
			t.Fatalf("unexpected skipped summary: %+v", skipped)
		}

		for _, task := range okTasks {
			final := waitForStatus(t, task.ID, domain.TaskStatusSucceeded)
			if final.ReplayCount != 1 {
				t.Fatalf("expected replay_count == 1 for task %s, got %+v", task.ID, final)
			}
		}
		for _, task := range disabledTasks {
			after := h.getTask(task.ID)
			if after.Status != string(domain.TaskStatusDeadLetter) || after.ReplayCount != 0 {
				t.Fatalf("disabled endpoint dead letter %s must stay untouched, got %+v", task.ID, after)
			}
		}
	})
}
