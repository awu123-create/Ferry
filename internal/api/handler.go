package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/config"
)

const (
	defaultCancelLockTTL  = 10 * time.Second
	defaultRequestTimeout = 5 * time.Second
	readinessTimeout      = 2 * time.Second
)

// HandlerConfig 配置 HTTP API 的入站校验上限、默认任务参数、请求截止时间与时钟来源。
type HandlerConfig struct {
	DefaultMaxAttempts int
	DefaultTaskWindow  time.Duration
	MaxPayloadBytes    int
	CancelLockTTL      time.Duration
	RequestTimeout     time.Duration
	Clock              func() time.Time
}

type readinessResponse struct {
	Status       string            `json:"status"`
	Dependencies map[string]string `json:"dependencies,omitempty"`
}

// Handler 通过标准库 net/http 暴露 Ferry 控制面 REST 接口与健康检查端点。
type Handler struct {
	log       *zap.Logger
	endpoints EndpointStore
	tasks     TaskStore
	locker    ExecutionLocker
	delayed   DelayedCanceller
	checks    []ReadinessCheck
	draining  atomic.Bool
	cfg       HandlerConfig
	mux       *http.ServeMux
}

// NewHandler 构造 HTTP 控制面处理器并注册全部路由。
func NewHandler(
	log *zap.Logger,
	endpoints EndpointStore,
	tasks TaskStore,
	locker ExecutionLocker,
	delayed DelayedCanceller,
	checks []ReadinessCheck,
	cfg HandlerConfig,
) (*Handler, error) {
	if endpoints == nil {
		return nil, fmt.Errorf("api handler requires an EndpointStore")
	}
	if tasks == nil {
		return nil, fmt.Errorf("api handler requires a TaskStore")
	}
	if locker == nil {
		return nil, fmt.Errorf("api handler requires an ExecutionLocker")
	}
	if delayed == nil {
		return nil, fmt.Errorf("api handler requires a DelayedCanceller")
	}
	normalizedChecks := make([]ReadinessCheck, 0, len(checks))
	seenChecks := make(map[string]struct{}, len(checks))
	for _, check := range checks {
		name := strings.TrimSpace(check.Name)
		if name == "" {
			return nil, fmt.Errorf("readiness check name must not be empty")
		}
		if check.Probe == nil {
			return nil, fmt.Errorf("readiness check %q requires a non-nil Probe", name)
		}
		if _, dup := seenChecks[name]; dup {
			return nil, fmt.Errorf("duplicate readiness check %q", name)
		}
		seenChecks[name] = struct{}{}
		normalizedChecks = append(normalizedChecks, ReadinessCheck{
			Name:     name,
			Probe:    check.Probe,
			Critical: check.Critical,
		})
	}
	if log == nil {
		log = zap.NewNop()
	}
	if cfg.DefaultMaxAttempts <= 0 {
		cfg.DefaultMaxAttempts = config.DefaultMaxAttempts
	}
	if cfg.DefaultTaskWindow <= 0 {
		cfg.DefaultTaskWindow = config.DefaultTaskWindow
	}
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = config.DefaultMaxPayloadBytes
	}
	if cfg.CancelLockTTL <= 0 {
		cfg.CancelLockTTL = defaultCancelLockTTL
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = defaultRequestTimeout
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}

	h := &Handler{
		log:       log,
		endpoints: endpoints,
		tasks:     tasks,
		locker:    locker,
		delayed:   delayed,
		checks:    normalizedChecks,
		cfg:       cfg,
		mux:       http.NewServeMux(),
	}
	h.registerRoutes()
	return h, nil
}

// MarkNotReady 标记控制面已进入停机排空阶段，使 /readyz 立即返回 503 通知外部摘流。
func (h *Handler) MarkNotReady() {
	h.draining.Store(true)
}

// ServeHTTP 将入站 HTTP 请求分发给已配置的 ServeMux。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) now() time.Time {
	return h.cfg.Clock().UTC()
}

func (h *Handler) registerRoutes() {
	h.mux.HandleFunc("GET /healthz", h.handleHealthz)
	h.mux.HandleFunc("GET /readyz", h.handleReadyz)

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/endpoints", h.handleCreateEndpoint)
	v1.HandleFunc("GET /v1/endpoints", h.handleListEndpoints)
	v1.HandleFunc("GET /v1/endpoints/{id}", h.handleGetEndpoint)
	v1.HandleFunc("PATCH /v1/endpoints/{id}", h.handleUpdateEndpoint)

	v1.HandleFunc("POST /v1/tasks", h.handleCreateTask)
	v1.HandleFunc("GET /v1/tasks", h.handleListTasks)
	v1.HandleFunc("GET /v1/tasks/{id}", h.handleGetTask)
	v1.HandleFunc("GET /v1/tasks/{id}/attempts", h.handleListTaskAttempts)
	v1.HandleFunc("POST /v1/tasks/{id}/cancel", h.handleCancelTask)
	v1.HandleFunc("POST /v1/tasks/{id}/replay", h.handleReplayTask)
	v1.HandleFunc("POST /v1/dlq/replay", h.handleReplayDeadLetters)

	h.mux.Handle("/v1/", withRequestTimeout(v1, h.cfg.RequestTimeout))
}

func withRequestTimeout(next http.Handler, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if h.draining.Load() {
		writeErrorJSON(w, http.StatusServiceUnavailable, errCodeNotReady, errMsgNotReady)
		return
	}
	if len(h.checks) == 0 {
		writeJSON(w, http.StatusOK, readinessResponse{Status: "ready"})
		return
	}

	// 并发探活所有依赖：防止可降级依赖（如 Redis/Kafka）挂死耗尽 2s 共享超时，误杀硬依赖（PG）导致整站 503。
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()

	errs := make([]error, len(h.checks))
	var wg sync.WaitGroup
	for i, check := range h.checks {
		wg.Add(1)
		go func(idx int, c ReadinessCheck) {
			defer wg.Done()
			errs[idx] = c.Probe.Ping(ctx)
		}(i, check)
	}
	wg.Wait()

	deps := make(map[string]string, len(h.checks))
	criticalFailed := false
	degraded := false
	for i, check := range h.checks {
		if errs[i] == nil {
			deps[check.Name] = "ok"
			continue
		}
		deps[check.Name] = "down"
		if check.Critical {
			criticalFailed = true
			h.log.Warn("critical readiness probe failed", zap.String("dependency", check.Name), zap.Error(errs[i]))
		} else {
			degraded = true
			h.log.Warn("optional readiness probe degraded", zap.String("dependency", check.Name), zap.Error(errs[i]))
		}
	}

	if criticalFailed {
		writeErrorJSON(w, http.StatusServiceUnavailable, errCodeNotReady, errMsgNotReady)
		return
	}
	status := "ready"
	if degraded {
		status = "degraded"
	}
	writeJSON(w, http.StatusOK, readinessResponse{
		Status:       status,
		Dependencies: deps,
	})
}
