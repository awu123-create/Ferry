package api

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"go.uber.org/zap"
)

// decodeJSONBody 在 http.MaxBytesReader 限流下读取整个请求体并严格解码为 JSON 对象：
// 空体、全空白体与顶层非 `{` 字面量（含 null）一律写 400 INVALID_JSON 并返回 false。
// 读取失败按根因分流：超限写 400、超时经 writeDomainError 写 504、客户端断连仅记 Debug 日志。
func (h *Handler) decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) bool {
	raw, ok := h.readBody(w, r, maxBytes)
	if !ok {
		return false
	}
	if err := decodeStrictJSONObject(raw, dst); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidJSON, err.Error())
		return false
	}
	return true
}

// decodeOptionalJSONBody 与 decodeJSONBody 共用严格对象解码，但把空/全空白体视同 `{}`。
func (h *Handler) decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) bool {
	raw, ok := h.readBody(w, r, maxBytes)
	if !ok {
		return false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return true
	}
	if err := decodeStrictJSONObject(raw, dst); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidJSON, err.Error())
		return false
	}
	return true
}

// readBody 在 http.MaxBytesReader 限流下读取整个请求体并按根因分流响应：
//   - 超过字节上限：400 INVALID_JSON（文案固定，不回显底层错误）；
//   - 读取超时：包装 context.DeadlineExceeded 交 writeDomainError 记 Error 日志并返回 504；
//   - 客户端主动断连：包装 context.Canceled 交 writeDomainError 仅记 Debug 日志；
//   - 其余 I/O 错误：服务端记 Warn 日志保留排查线索，对外写 400 INVALID_JSON 且不回显底层错误。
func (h *Handler) readBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, bool) {
	// 无待读请求体时直接返回（此时 net/http 已启动 backgroundRead 监听断连，绝不能对其底层连接挂 SetReadDeadline，
	// 否则请求超时会误触 backgroundRead 永久取消整条 Keep-Alive 连接的父级 ctx）。
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return nil, true
	}
	// 仅在存在未读请求体（startBackgroundRead 尚未启动）时绑定读截止时间：
	// 正常读至 EOF 时 net/http 内部 noteEOF -> startBackgroundRead 会在锁内自动清零 SetReadDeadline；
	// 慢请求体到点唤醒报错时连接未读完即提前关闭，不会流入 Keep-Alive 池。
	if deadline, ok := r.Context().Deadline(); ok {
		_ = http.NewResponseController(w).SetReadDeadline(deadline)
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err == nil {
		return raw, true
	}

	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidJSON, "request body must not exceed the allowed byte size")
		return nil, false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		h.writeDomainError(w, r, fmt.Errorf("read request body: %w", context.DeadlineExceeded))
		return nil, false
	}
	if errors.Is(r.Context().Err(), context.Canceled) {
		h.writeDomainError(w, r, fmt.Errorf("read request body: %w", context.Canceled))
		return nil, false
	}
	h.log.Warn("read request body failed", zap.Error(err))
	writeErrorJSON(w, http.StatusBadRequest, errCodeInvalidJSON, "failed to read request body")
	return nil, false
}

// decodeStrictJSONObject 校验非空字节为顶层 JSON 对象后解码到 dst：
// json/v2 对结构体遇到顶层字面量 null 是空操作且不报错，必须在这里直接拒绝。
func decodeStrictJSONObject(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("request body must be a JSON object")
	}
	return json.Unmarshal(raw, dst, json.RejectUnknownMembers(true))
}
