package api

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

const maxReplayRequestBodyBytes = 64 << 10

// replayDeadLettersRequest 通过指针字段区分“未传入”与“显式空值”，支撑勾选与条件两种互斥筛选模式。
type replayDeadLettersRequest struct {
	EndpointID *string    `json:"endpoint_id,omitempty"`
	From       *time.Time `json:"from,omitempty"`
	To         *time.Time `json:"to,omitempty"`
	TaskIDs    *[]string  `json:"task_ids,omitempty"`
}

type skippedDisabledEndpointResponse struct {
	EndpointID   uuid.UUID `json:"endpoint_id"`
	Name         string    `json:"name"`
	SkippedCount int       `json:"skipped_count"`
}

type replayDeadLettersResponse struct {
	ReplayedCount            int                               `json:"replayed_count"`
	TaskIDs                  []uuid.UUID                       `json:"task_ids"`
	Truncated                bool                              `json:"truncated"`
	SkippedDisabledEndpoints []skippedDisabledEndpointResponse `json:"skipped_disabled_endpoints"`
}

// handleReplayDeadLetters 批量重放 DEAD_LETTER 任务：
// task_ids 非空时为勾选模式（与 endpoint_id/from/to 互斥），否则按条件筛选模式执行；
// 空体或全空白体等价于 `{}`。
func (h *Handler) handleReplayDeadLetters(w http.ResponseWriter, r *http.Request) {
	var req replayDeadLettersRequest
	if err := decodeOptionalJSONBody(w, r, maxReplayRequestBodyBytes, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidJSON, err.Error())
		return
	}

	var filter domain.DeadLetterReplayFilter
	if req.TaskIDs != nil {
		if req.EndpointID != nil || req.From != nil || req.To != nil {
			writeErrorJSON(w, http.StatusBadRequest, errCodeValidation, "task_ids cannot be combined with endpoint_id, from or to")
			return
		}
		if len(*req.TaskIDs) == 0 || len(*req.TaskIDs) > domain.MaxDeadLetterReplayBatch {
			writeErrorJSON(w, http.StatusBadRequest, errCodeValidation, fmt.Sprintf("task_ids must contain between 1 and %d entries", domain.MaxDeadLetterReplayBatch))
			return
		}

		taskIDs := make([]uuid.UUID, 0, len(*req.TaskIDs))
		seen := make(map[uuid.UUID]struct{}, len(*req.TaskIDs))
		for _, rawID := range *req.TaskIDs {
			id, err := uuid.Parse(strings.TrimSpace(rawID))
			if err != nil {
				writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidTaskID, "task_ids entries must be valid UUIDs")
				return
			}
			if _, dup := seen[id]; dup {
				writeErrorJSON(w, http.StatusBadRequest, errCodeValidation, "task_ids must not contain duplicate task ids")
				return
			}
			seen[id] = struct{}{}
			taskIDs = append(taskIDs, id)
		}
		filter.TaskIDs = taskIDs
	} else {
		if req.EndpointID != nil {
			endpointID, err := uuid.Parse(strings.TrimSpace(*req.EndpointID))
			if err != nil {
				writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidEndpointID, "endpoint_id must be a valid UUID")
				return
			}
			filter.EndpointID = &endpointID
		}
		filter.From = req.From
		filter.To = req.To
		if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
			writeErrorJSON(w, http.StatusBadRequest, errCodeValidation, "from must not be after to")
			return
		}
	}

	res, err := h.tasks.ReplayDeadLetters(r.Context(), filter, h.cfg.DefaultTaskWindow, h.now())
	if err != nil {
		h.writeDomainError(w, err)
		return
	}

	skipped := make([]skippedDisabledEndpointResponse, 0, len(res.SkippedDisabledEndpoints))
	for _, item := range res.SkippedDisabledEndpoints {
		skipped = append(skipped, skippedDisabledEndpointResponse{
			EndpointID:   item.EndpointID,
			Name:         item.Name,
			SkippedCount: item.SkippedCount,
		})
	}
	writeJSON(w, http.StatusOK, replayDeadLettersResponse{
		ReplayedCount:            len(res.TaskIDs),
		TaskIDs:                  res.TaskIDs,
		Truncated:                res.Truncated,
		SkippedDisabledEndpoints: skipped,
	})
}
