package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"

	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/domain"
)

const (
	errCodeNotReady              = "NOT_READY"
	errCodeInvalidJSON           = "INVALID_JSON"
	errCodeInvalidEndpointID     = "INVALID_ENDPOINT_ID"
	errCodeInvalidTaskID         = "INVALID_TASK_ID"
	errCodeValidation            = "VALIDATION_ERROR"
	errCodeEndpointDisabled      = "ENDPOINT_DISABLED"
	errCodeEndpointNotFound      = "ENDPOINT_NOT_FOUND"
	errCodeEndpointConflict      = "ENDPOINT_CONFLICT"
	errCodeTaskNotFound          = "TASK_NOT_FOUND"
	errCodeIdempotencyConflict   = "IDEMPOTENCY_CONFLICT"
	errCodeTaskNotCancellable    = "TASK_NOT_CANCELLABLE"
	errCodeTaskNotReplayable     = "TASK_NOT_REPLAYABLE"
	errCodeTaskExecutionInFlight = "TASK_EXECUTION_IN_FLIGHT"
	errCodeGatewayTimeout        = "GATEWAY_TIMEOUT"
	errCodeInternal              = "INTERNAL_ERROR"

	errMsgNotReady       = "dependency readiness check failed"
	errMsgGatewayTimeout = "request timed out"
	errMsgInternal       = "internal server error"
)

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, body)
}

func writeErrorJSON(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorEnvelope{
		Error: errorDetail{
			Code:    code,
			Message: message,
		},
	})
}

func (h *Handler) writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	var valErr domain.ValidationError
	switch {
	case errors.As(err, &valErr):
		writeErrorJSON(w, http.StatusBadRequest, errCodeValidation, valErr.Error())
	case errors.Is(err, context.Canceled) && r != nil && errors.Is(r.Context().Err(), context.Canceled):
		// 客户端已主动断开连接：不再写响应与 Error 告警，仅记 Debug 日志降级保留排查线索。
		h.log.Debug("client canceled api request", zap.Error(err))
	case errors.Is(err, domain.ErrValidation):
		h.writeSentinelError(w, http.StatusBadRequest, errCodeValidation, domain.ErrValidation, err)
	case errors.Is(err, domain.ErrEndpointDisabled):
		h.writeSentinelError(w, http.StatusBadRequest, errCodeEndpointDisabled, domain.ErrEndpointDisabled, err)
	case errors.Is(err, domain.ErrEndpointNotFound):
		h.writeSentinelError(w, http.StatusNotFound, errCodeEndpointNotFound, domain.ErrEndpointNotFound, err)
	case errors.Is(err, domain.ErrEndpointConflict):
		h.writeSentinelError(w, http.StatusConflict, errCodeEndpointConflict, domain.ErrEndpointConflict, err)
	case errors.Is(err, domain.ErrTaskNotFound):
		h.writeSentinelError(w, http.StatusNotFound, errCodeTaskNotFound, domain.ErrTaskNotFound, err)
	case errors.Is(err, domain.ErrIdempotencyConflict):
		h.writeSentinelError(w, http.StatusConflict, errCodeIdempotencyConflict, domain.ErrIdempotencyConflict, err)
	case errors.Is(err, domain.ErrTaskNotCancellable):
		h.writeSentinelError(w, http.StatusConflict, errCodeTaskNotCancellable, domain.ErrTaskNotCancellable, err)
	case errors.Is(err, domain.ErrTaskNotReplayable):
		h.writeSentinelError(w, http.StatusConflict, errCodeTaskNotReplayable, domain.ErrTaskNotReplayable, err)
	case errors.Is(err, domain.ErrTaskExecutionInFlight):
		h.writeSentinelError(w, http.StatusConflict, errCodeTaskExecutionInFlight, domain.ErrTaskExecutionInFlight, err)
	case errors.Is(err, context.DeadlineExceeded):
		h.log.Error("api request timed out", zap.Error(err))
		writeErrorJSON(w, http.StatusGatewayTimeout, errCodeGatewayTimeout, errMsgGatewayTimeout)
	default:
		h.log.Error("unhandled api error", zap.Error(err))
		writeErrorJSON(w, http.StatusInternalServerError, errCodeInternal, errMsgInternal)
	}
}

func (h *Handler) writeSentinelError(w http.ResponseWriter, status int, code string, sentinel, err error) {
	if err.Error() != sentinel.Error() {
		h.log.Warn("domain error with wrapped context", zap.String("code", code), zap.Error(err))
	}
	writeErrorJSON(w, status, code, sentinel.Error())
}
