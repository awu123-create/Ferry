package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/logger"
)

const maxReceiverBodyBytes = 4 << 20

type taskDeliveryStat struct {
	TaskID            string    `json:"task_id"`
	Count             int       `json:"count"`
	SignatureValid    bool      `json:"signature_valid"`
	SignatureChecked  bool      `json:"signature_checked"`
	LastAttempt       int       `json:"last_attempt"`
	LastStatus        int       `json:"last_status"`
	LastPayloadSHA256 string    `json:"last_payload_sha256"`
	LastBody          string    `json:"last_body"`
	LastReceivedAt    time.Time `json:"last_received_at"`
}

type receiver struct {
	log           *zap.Logger
	defaultSecret string
	defaultStatus int
	defaultDelay  time.Duration

	mu            sync.RWMutex
	totalReceived int
	tasks         map[string]taskDeliveryStat
}

func newReceiver(log *zap.Logger, cfg config.ReceiverConfig) *receiver {
	if log == nil {
		log = zap.NewNop()
	}
	return &receiver{
		log:           log,
		defaultSecret: cfg.SigningSecret,
		defaultStatus: cfg.DefaultStatus,
		defaultDelay:  cfg.DefaultDelay,
		tasks:         make(map[string]taskDeliveryStat),
	}
}

func (rec *receiver) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", rec.handleHealthz)
	mux.HandleFunc("POST /webhook", rec.handleWebhook)
	mux.HandleFunc("POST /webhook/{status}", rec.handleWebhook)
	mux.HandleFunc("GET /stats", rec.handleStats)
	mux.HandleFunc("GET /stats/{task_id}", rec.handleTaskStats)
	mux.HandleFunc("POST /reset", rec.handleReset)
	return mux
}

func (rec *receiver) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSONResponse(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (rec *receiver) handleWebhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReceiverBodyBytes))
	if err != nil {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}

	// 故障注入参数先于 delay_ms 睡眠与统计记录完成解析与校验；
	// 校验失败的请求不睡眠、不递增 totalReceived、不写入 tasks 统计。
	query := r.URL.Query()
	failFirst, hasFailFirst, failRate, hasFailRate, err := parseFailInjection(query)
	if err != nil {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	taskID := strings.TrimSpace(r.Header.Get("X-Ferry-Task-ID"))
	if hasFailFirst && taskID == "" {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": "fail_first requires non-empty X-Ferry-Task-ID header"})
		return
	}

	attemptNo, _ := strconv.Atoi(strings.TrimSpace(r.Header.Get("X-Ferry-Attempt")))
	sigHeader := r.Header.Get("X-Ferry-Signature")
	tsHeader := strings.TrimSpace(r.Header.Get("X-Ferry-Timestamp"))

	secret := rec.defaultSecret
	if querySecret := query.Get("secret"); querySecret != "" {
		secret = querySecret
	}

	sigChecked := false
	sigValid := true
	if secret != "" {
		sigChecked = true
		ts, parseErr := strconv.ParseInt(tsHeader, 10, 64)
		sigValid = parseErr == nil && domain.VerifyPayloadSignature(secret, sigHeader, ts, body)
	}

	delay := rec.resolveDelay(r)
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}

	retryAfter := strings.TrimSpace(query.Get("retry_after"))

	sha := domain.ComputePayloadSHA256(body)
	// 单次互斥临界区内一次性完成递增计数、判定响应状态码与更新统计，
	// 保证同 task_id 并发请求的 fail_first 判定原子可见。
	statusCode := rec.record(
		r, taskID, attemptNo, sha, string(body), sigChecked, sigValid,
		failFirst, hasFailFirst, failRate, hasFailRate,
	)

	// Retry-After 仅在最终状态码 >= 400 且查询串显式携带非空值时写入。
	if retryAfter != "" && statusCode >= http.StatusBadRequest {
		w.Header().Set("Retry-After", retryAfter)
	}

	rec.log.Info(
		"chaos receiver handled delivery",
		zap.String("task_id", taskID),
		zap.Int("attempt", attemptNo),
		zap.Int("status", statusCode),
		zap.Bool("signature_checked", sigChecked),
		zap.Bool("signature_valid", sigValid),
	)

	writeJSONResponse(w, statusCode, map[string]any{
		"received":          true,
		"task_id":           taskID,
		"attempt":           attemptNo,
		"status":            statusCode,
		"signature_checked": sigChecked,
		"signature_valid":   sigValid,
		"payload_sha256":    sha,
	})
}

// parseFailInjection 解析并校验互斥的 fail_first / fail_rate 故障注入参数：
// 同键重复出现、两键同传、空值、非非负整数与非 [0,1] 有限浮点均返回错误。
func parseFailInjection(query url.Values) (failFirst int, hasFailFirst bool, failRate float64, hasFailRate bool, err error) {
	firstVals, firstOK := query["fail_first"]
	rateVals, rateOK := query["fail_rate"]
	if len(firstVals) > 1 || len(rateVals) > 1 {
		return 0, false, 0, false, errors.New("fail_first and fail_rate must appear at most once")
	}
	if firstOK && rateOK {
		return 0, false, 0, false, errors.New("fail_first and fail_rate are mutually exclusive")
	}
	if firstOK {
		raw := strings.TrimSpace(firstVals[0])
		if raw == "" {
			return 0, false, 0, false, errors.New("fail_first must not be empty")
		}
		n, parseErr := strconv.Atoi(raw)
		if parseErr != nil || n < 0 {
			return 0, false, 0, false, errors.New("fail_first must be a non-negative integer")
		}
		return n, true, 0, false, nil
	}
	if rateOK {
		raw := strings.TrimSpace(rateVals[0])
		if raw == "" {
			return 0, false, 0, false, errors.New("fail_rate must not be empty")
		}
		p, parseErr := strconv.ParseFloat(raw, 64)
		if parseErr != nil || math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 1 {
			return 0, false, 0, false, errors.New("fail_rate must be a finite number between 0 and 1")
		}
		return 0, false, p, true, nil
	}
	return 0, false, 0, false, nil
}

func (rec *receiver) resolveDelay(r *http.Request) time.Duration {
	if raw := strings.TrimSpace(r.URL.Query().Get("delay_ms")); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms >= 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return rec.defaultDelay
}

func (rec *receiver) resolveStatus(r *http.Request) int {
	if raw := strings.TrimSpace(r.PathValue("status")); raw != "" {
		if code, err := strconv.Atoi(raw); err == nil && code >= 100 && code <= 599 {
			return code
		}
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("status")); raw != "" {
		if code, err := strconv.Atoi(raw); err == nil && code >= 100 && code <= 599 {
			return code
		}
	}
	return rec.defaultStatus
}

// record 在单次互斥临界区内递增接收计数、结合故障注入参数判定本次响应状态码，
// 并更新 totalReceived 与 tasks 统计后返回最终状态码。
func (rec *receiver) record(
	r *http.Request,
	taskID string,
	attemptNo int,
	sha, body string,
	sigChecked, sigValid bool,
	failFirst int, hasFailFirst bool,
	failRate float64, hasFailRate bool,
) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()

	rec.totalReceived++

	statusCode := rec.resolveStatus(r)
	if hasFailFirst || hasFailRate {
		// fail_first 复用累计接收次数判定：递增后的第 nextCount 次接收在 N 以内即注入失败；
		// fail_rate 用并发安全的 rand.Float64() 采样，取值 [0.0, 1.0)：p == 0 恒不失败，p == 1 恒失败。
		nextCount := 0
		if taskID != "" {
			nextCount = rec.tasks[taskID].Count + 1
		}
		shouldFail := false
		if hasFailFirst {
			shouldFail = nextCount <= failFirst
		} else {
			shouldFail = rand.Float64() < failRate
		}
		if shouldFail {
			if statusCode < http.StatusBadRequest {
				statusCode = http.StatusInternalServerError
			}
		} else {
			statusCode = http.StatusOK
		}
	}
	// 开启验签且验签失败时，401 维持最高优先级覆盖（接收次数与 LastStatus 同步按 401 记录）。
	if !sigValid {
		statusCode = http.StatusUnauthorized
	}
	if taskID != "" {
		stat := rec.tasks[taskID]
		stat.TaskID = taskID
		stat.Count++
		stat.SignatureChecked = sigChecked
		stat.SignatureValid = sigValid
		stat.LastAttempt = attemptNo
		stat.LastStatus = statusCode
		stat.LastPayloadSHA256 = sha
		stat.LastBody = body
		stat.LastReceivedAt = time.Now().UTC()
		rec.tasks[taskID] = stat
	}
	return statusCode
}

func (rec *receiver) handleStats(w http.ResponseWriter, _ *http.Request) {
	rec.mu.RLock()
	defer rec.mu.RUnlock()

	tasksCopy := make(map[string]taskDeliveryStat, len(rec.tasks))
	for k, v := range rec.tasks {
		tasksCopy[k] = v
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"total_received": rec.totalReceived,
		"tasks":          tasksCopy,
	})
}

func (rec *receiver) handleTaskStats(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.PathValue("task_id"))

	rec.mu.RLock()
	stat, ok := rec.tasks[taskID]
	rec.mu.RUnlock()

	if !ok {
		writeJSONResponse(w, http.StatusNotFound, map[string]string{"error": "task not recorded"})
		return
	}
	writeJSONResponse(w, http.StatusOK, stat)
}

func (rec *receiver) handleReset(w http.ResponseWriter, _ *http.Request) {
	rec.mu.Lock()
	rec.totalReceived = 0
	rec.tasks = make(map[string]taskDeliveryStat)
	rec.mu.Unlock()
	writeJSONResponse(w, http.StatusOK, map[string]string{"status": "reset"})
}

func writeJSONResponse(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, body)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "chaos-receiver failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.LoadReceiverConfig()
	if err != nil {
		return err
	}
	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		return err
	}
	defer func() {
		_ = log.Sync()
	}()

	rec := newReceiver(log, cfg)
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           rec.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Info("chaos-receiver listening", zap.String("addr", cfg.HTTPAddr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}
