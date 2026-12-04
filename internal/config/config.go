package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// minDefaultMaxAttempts 与 maxDefaultMaxAttempts 与 domain.MinTaskMaxAttempts/MaxTaskMaxAttempts 及 SQL CHECK 约束保持一致。
	minDefaultMaxAttempts = 1
	maxDefaultMaxAttempts = 20
	minHTTPStatusCode     = 100
	maxHTTPStatusCode     = 599
)

// 入站与退避的默认配置常量：环境变量未设置时的缺省值唯一收口在此处，
// domain 层只保留业务不变量边界，上层组装（api/handler、worker）直接引用本包常量。
const (
	// DefaultMaxAttempts 定义入站省略 max_attempts 时的默认投递尝试上限（首次投递 + 5 次 Retry）。
	DefaultMaxAttempts = 6
	// DefaultTaskWindow 定义入站省略 deadline_at 时的默认生命周期窗口。
	DefaultTaskWindow = 2 * time.Hour
	// DefaultBackoffBase 起始退避间隔；默认 5 次 Retry 标称间隔为 5s -> 25s -> 2m05s -> 10m25s -> 30m。
	DefaultBackoffBase = 5 * time.Second
	// DefaultBackoffMultiplier 指数放大系数。
	DefaultBackoffMultiplier = 5.0
	// DefaultBackoffCap 退避间隔封顶。
	DefaultBackoffCap = 30 * time.Minute
	// DefaultBackoffJitterRatio 随机零头占比（0 可关闭零头）。
	DefaultBackoffJitterRatio = 0.1
	// DefaultBackoffJitterCap 随机零头绝对上限。
	DefaultBackoffJitterCap = 30 * time.Second
)

// 入站校验上限、调度轮询与后台对账的共享默认常量：环境变量解析缺省值与
// 组件构造函数的零值回填统一引用本组常量，同一条默认规则只保留一份实现。
const (
	// DefaultMaxPayloadBytes 定义单条任务载荷与请求体的字节上限（1 MiB）。
	DefaultMaxPayloadBytes = 1 << 20
	// DefaultOutboxBatchSize / DefaultOutboxPollInterval / DefaultOutboxBatchTimeout
	// 定义 Outbox Relay 单批数量、定时轮询间隔与单批事务超时。
	DefaultOutboxBatchSize    = 100
	DefaultOutboxPollInterval = 500 * time.Millisecond
	DefaultOutboxBatchTimeout = 5 * time.Second
	// DefaultDelayedPollInterval / DefaultDelayedBatchSize / DefaultDelayedLeaseTTL
	// 定义延迟池转发器的轮询间隔、单批数量与 Schedule Lease 时长。
	DefaultDelayedPollInterval = 100 * time.Millisecond
	DefaultDelayedBatchSize    = 100
	DefaultDelayedLeaseTTL     = 30 * time.Second
	// DefaultSchedulerErrorBackoffCap 定义调度循环出错退避的封顶间隔。
	DefaultSchedulerErrorBackoffCap = 5 * time.Second
	// DefaultReconcileInterval / DefaultReconcileGrace / DefaultReconcileBatchSize
	// 定义后台对账循环的周期、宽限期与单页数量；MaxReconcileBatchSize 为单页合法上限。
	DefaultReconcileInterval  = 60 * time.Second
	DefaultReconcileGrace     = 60 * time.Second
	DefaultReconcileBatchSize = 500
	MaxReconcileBatchSize     = 1000
	// DefaultWorkerConcurrency / DefaultExecutionLockGrace / DefaultExecutionLockFallbackDelay
	// 定义 Worker 并发度、执行锁保护余量与抢锁争用兜底时长。
	DefaultWorkerConcurrency          = 32
	DefaultExecutionLockGrace         = 15 * time.Second
	DefaultExecutionLockFallbackDelay = 5 * time.Second
	// DefaultMaxResponseSnippetBytes 定义出站响应片段的截断上限。
	DefaultMaxResponseSnippetBytes = 1024
	// DefaultShutdownDrainTimeout 定义进程停机排空在途工作的超时上限。
	DefaultShutdownDrainTimeout = 25 * time.Second
)

// ServerConfig 保存 ferry-server 的 12-Factor 环境变量配置。
type ServerConfig struct {
	HTTPAddr                 string
	MetricsAddr              string
	PostgresDSN              string
	KafkaBrokers             []string
	KafkaReadyTopic          string
	KafkaReadyPartitions     int32
	KafkaDeliveryTimeout     time.Duration
	RedisAddr                string
	RedisPassword            string
	RedisDB                  int
	LogLevel                 string
	SlowSQLThreshold         time.Duration
	DefaultMaxAttempts       int
	DefaultTaskWindow        time.Duration
	OutboxBatchSize          int
	OutboxPollInterval       time.Duration
	OutboxBatchTimeout       time.Duration
	DelayedPollInterval      time.Duration
	DelayedBatchSize         int
	DelayedLeaseTTL          time.Duration
	SchedulerErrorBackoffCap time.Duration
	ReconcileInterval        time.Duration
	ReconcileGrace           time.Duration
	ReconcileBatchSize       int
	MaxPayloadBytes          int
	ShutdownDrainTimeout     time.Duration
}

// WorkerConfig 保存 ferry-worker 的 12-Factor 环境变量配置。
type WorkerConfig struct {
	ProbeAddr                  string
	MetricsAddr                string
	PostgresDSN                string
	KafkaBrokers               []string
	KafkaReadyTopic            string
	KafkaGroupID               string
	RedisAddr                  string
	RedisPassword              string
	RedisDB                    int
	LogLevel                   string
	SlowSQLThreshold           time.Duration
	WorkerConcurrency          int
	ExecutionLockGrace         time.Duration
	ExecutionLockFallbackDelay time.Duration
	BackoffBase                time.Duration
	BackoffMultiplier          float64
	BackoffCap                 time.Duration
	BackoffJitterRatio         float64
	BackoffJitterCap           time.Duration
	MaxResponseSnippetBytes    int
	ShutdownDrainTimeout       time.Duration
}

// ReceiverConfig 保存 chaos-receiver 的 12-Factor 环境变量配置。
type ReceiverConfig struct {
	HTTPAddr      string
	SigningSecret string
	DefaultStatus int
	DefaultDelay  time.Duration
	LogLevel      string
}

// LoadServerConfig 解析并校验 ferry-server 的环境变量配置。
func LoadServerConfig() (ServerConfig, error) {
	cfg := ServerConfig{
		HTTPAddr:                 envString("FERRY_HTTP_ADDR", ":8080"),
		MetricsAddr:              envString("FERRY_METRICS_ADDR", ":2112"),
		PostgresDSN:              envString("FERRY_PG_DSN", "postgres://ferry:ferry@localhost:5432/ferry?sslmode=disable"),
		KafkaBrokers:             envCSV("FERRY_KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaReadyTopic:          envString("FERRY_KAFKA_READY_TOPIC", "ferry.tasks.ready"),
		KafkaReadyPartitions:     12,
		KafkaDeliveryTimeout:     10 * time.Second,
		RedisAddr:                envString("FERRY_REDIS_ADDR", "localhost:6379"),
		RedisPassword:            envString("FERRY_REDIS_PASSWORD", ""),
		RedisDB:                  0,
		LogLevel:                 envString("FERRY_LOG_LEVEL", "info"),
		SlowSQLThreshold:         200 * time.Millisecond,
		DefaultMaxAttempts:       DefaultMaxAttempts,
		DefaultTaskWindow:        DefaultTaskWindow,
		OutboxBatchSize:          DefaultOutboxBatchSize,
		OutboxPollInterval:       DefaultOutboxPollInterval,
		OutboxBatchTimeout:       DefaultOutboxBatchTimeout,
		DelayedPollInterval:      DefaultDelayedPollInterval,
		DelayedBatchSize:         DefaultDelayedBatchSize,
		DelayedLeaseTTL:          DefaultDelayedLeaseTTL,
		SchedulerErrorBackoffCap: DefaultSchedulerErrorBackoffCap,
		ReconcileInterval:        DefaultReconcileInterval,
		ReconcileGrace:           DefaultReconcileGrace,
		ReconcileBatchSize:       DefaultReconcileBatchSize,
		MaxPayloadBytes:          DefaultMaxPayloadBytes,
		ShutdownDrainTimeout:     DefaultShutdownDrainTimeout,
	}

	var err error
	if cfg.KafkaReadyPartitions, err = envInt32("FERRY_KAFKA_READY_PARTITIONS", cfg.KafkaReadyPartitions); err != nil {
		return ServerConfig{}, err
	}
	if cfg.KafkaDeliveryTimeout, err = envDuration("FERRY_KAFKA_DELIVERY_TIMEOUT", cfg.KafkaDeliveryTimeout); err != nil {
		return ServerConfig{}, err
	}
	if cfg.RedisDB, err = envInt("FERRY_REDIS_DB", cfg.RedisDB); err != nil {
		return ServerConfig{}, err
	}
	if cfg.SlowSQLThreshold, err = envDuration("FERRY_SLOW_SQL_THRESHOLD", cfg.SlowSQLThreshold); err != nil {
		return ServerConfig{}, err
	}
	if cfg.DefaultMaxAttempts, err = envInt("FERRY_DEFAULT_MAX_ATTEMPTS", cfg.DefaultMaxAttempts); err != nil {
		return ServerConfig{}, err
	}
	if cfg.DefaultTaskWindow, err = envDuration("FERRY_DEFAULT_TASK_WINDOW", cfg.DefaultTaskWindow); err != nil {
		return ServerConfig{}, err
	}
	if cfg.OutboxBatchSize, err = envInt("FERRY_OUTBOX_BATCH_SIZE", cfg.OutboxBatchSize); err != nil {
		return ServerConfig{}, err
	}
	if cfg.OutboxPollInterval, err = envDuration("FERRY_OUTBOX_POLL_INTERVAL", cfg.OutboxPollInterval); err != nil {
		return ServerConfig{}, err
	}
	if cfg.OutboxBatchTimeout, err = envDuration("FERRY_OUTBOX_BATCH_TIMEOUT", cfg.OutboxBatchTimeout); err != nil {
		return ServerConfig{}, err
	}
	if cfg.DelayedPollInterval, err = envDuration("FERRY_DELAYED_POLL_INTERVAL", cfg.DelayedPollInterval); err != nil {
		return ServerConfig{}, err
	}
	if cfg.DelayedBatchSize, err = envInt("FERRY_DELAYED_BATCH_SIZE", cfg.DelayedBatchSize); err != nil {
		return ServerConfig{}, err
	}
	if cfg.DelayedLeaseTTL, err = envDuration("FERRY_DELAYED_LEASE_TTL", cfg.DelayedLeaseTTL); err != nil {
		return ServerConfig{}, err
	}
	if cfg.SchedulerErrorBackoffCap, err = envDuration("FERRY_SCHEDULER_ERROR_BACKOFF_CAP", cfg.SchedulerErrorBackoffCap); err != nil {
		return ServerConfig{}, err
	}
	if cfg.ReconcileInterval, err = envDuration("FERRY_RECONCILE_INTERVAL", cfg.ReconcileInterval); err != nil {
		return ServerConfig{}, err
	}
	if cfg.ReconcileGrace, err = envDuration("FERRY_RECONCILE_GRACE", cfg.ReconcileGrace); err != nil {
		return ServerConfig{}, err
	}
	if cfg.ReconcileBatchSize, err = envInt("FERRY_RECONCILE_BATCH_SIZE", cfg.ReconcileBatchSize); err != nil {
		return ServerConfig{}, err
	}
	if cfg.MaxPayloadBytes, err = envInt("FERRY_MAX_PAYLOAD_BYTES", cfg.MaxPayloadBytes); err != nil {
		return ServerConfig{}, err
	}
	if cfg.ShutdownDrainTimeout, err = envDuration("FERRY_SHUTDOWN_DRAIN_TIMEOUT", cfg.ShutdownDrainTimeout); err != nil {
		return ServerConfig{}, err
	}

	if err := cfg.validate(); err != nil {
		return ServerConfig{}, err
	}
	return cfg, nil
}

func (c ServerConfig) validate() error {
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("FERRY_HTTP_ADDR must not be empty")
	}
	if strings.TrimSpace(c.MetricsAddr) == "" {
		return fmt.Errorf("FERRY_METRICS_ADDR must not be empty")
	}
	if strings.TrimSpace(c.PostgresDSN) == "" {
		return fmt.Errorf("FERRY_PG_DSN must not be empty")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("FERRY_KAFKA_BROKERS must not be empty")
	}
	if strings.TrimSpace(c.KafkaReadyTopic) == "" {
		return fmt.Errorf("FERRY_KAFKA_READY_TOPIC must not be empty")
	}
	if c.KafkaReadyPartitions <= 0 {
		return fmt.Errorf("FERRY_KAFKA_READY_PARTITIONS must be > 0")
	}
	if strings.TrimSpace(c.RedisAddr) == "" {
		return fmt.Errorf("FERRY_REDIS_ADDR must not be empty")
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("FERRY_REDIS_DB must be >= 0")
	}
	if c.SlowSQLThreshold < 0 {
		return fmt.Errorf("FERRY_SLOW_SQL_THRESHOLD must be >= 0")
	}
	if c.DefaultMaxAttempts < minDefaultMaxAttempts || c.DefaultMaxAttempts > maxDefaultMaxAttempts {
		return fmt.Errorf("FERRY_DEFAULT_MAX_ATTEMPTS must be between %d and %d", minDefaultMaxAttempts, maxDefaultMaxAttempts)
	}
	if c.DefaultTaskWindow <= 0 {
		return fmt.Errorf("FERRY_DEFAULT_TASK_WINDOW must be > 0")
	}
	if c.OutboxBatchSize <= 0 {
		return fmt.Errorf("FERRY_OUTBOX_BATCH_SIZE must be > 0")
	}
	if c.OutboxPollInterval <= 0 {
		return fmt.Errorf("FERRY_OUTBOX_POLL_INTERVAL must be > 0")
	}
	if c.OutboxBatchTimeout <= 0 {
		return fmt.Errorf("FERRY_OUTBOX_BATCH_TIMEOUT must be > 0")
	}
	if c.KafkaDeliveryTimeout <= 0 {
		return fmt.Errorf("FERRY_KAFKA_DELIVERY_TIMEOUT must be > 0")
	}
	if c.KafkaDeliveryTimeout < c.OutboxBatchTimeout {
		return fmt.Errorf("FERRY_KAFKA_DELIVERY_TIMEOUT must be >= FERRY_OUTBOX_BATCH_TIMEOUT")
	}
	if c.DelayedPollInterval <= 0 {
		return fmt.Errorf("FERRY_DELAYED_POLL_INTERVAL must be > 0")
	}
	if c.DelayedBatchSize <= 0 {
		return fmt.Errorf("FERRY_DELAYED_BATCH_SIZE must be > 0")
	}
	if c.DelayedLeaseTTL <= 0 {
		return fmt.Errorf("FERRY_DELAYED_LEASE_TTL must be > 0")
	}
	if c.SchedulerErrorBackoffCap <= 0 {
		return fmt.Errorf("FERRY_SCHEDULER_ERROR_BACKOFF_CAP must be > 0")
	}
	if c.ReconcileInterval <= 0 {
		return fmt.Errorf("FERRY_RECONCILE_INTERVAL must be > 0")
	}
	if c.ReconcileGrace <= 0 {
		return fmt.Errorf("FERRY_RECONCILE_GRACE must be > 0")
	}
	if c.ReconcileBatchSize < 1 || c.ReconcileBatchSize > MaxReconcileBatchSize {
		return fmt.Errorf("FERRY_RECONCILE_BATCH_SIZE must be between 1 and %d", MaxReconcileBatchSize)
	}
	if c.MaxPayloadBytes <= 0 {
		return fmt.Errorf("FERRY_MAX_PAYLOAD_BYTES must be > 0")
	}
	if c.ShutdownDrainTimeout <= 0 {
		return fmt.Errorf("FERRY_SHUTDOWN_DRAIN_TIMEOUT must be > 0")
	}
	return nil
}

// LoadWorkerConfig 解析并校验 ferry-worker 的环境变量配置。
func LoadWorkerConfig() (WorkerConfig, error) {
	cfg := WorkerConfig{
		ProbeAddr:                  envString("FERRY_WORKER_PROBE_ADDR", ":8082"),
		MetricsAddr:                envString("FERRY_WORKER_METRICS_ADDR", ":2113"),
		PostgresDSN:                envString("FERRY_PG_DSN", "postgres://ferry:ferry@localhost:5432/ferry?sslmode=disable"),
		KafkaBrokers:               envCSV("FERRY_KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaReadyTopic:            envString("FERRY_KAFKA_READY_TOPIC", "ferry.tasks.ready"),
		KafkaGroupID:               envString("FERRY_KAFKA_GROUP_ID", "ferry-worker"),
		RedisAddr:                  envString("FERRY_REDIS_ADDR", "localhost:6379"),
		RedisPassword:              envString("FERRY_REDIS_PASSWORD", ""),
		RedisDB:                    0,
		LogLevel:                   envString("FERRY_LOG_LEVEL", "info"),
		SlowSQLThreshold:           200 * time.Millisecond,
		WorkerConcurrency:          DefaultWorkerConcurrency,
		ExecutionLockGrace:         DefaultExecutionLockGrace,
		ExecutionLockFallbackDelay: DefaultExecutionLockFallbackDelay,
		BackoffBase:                DefaultBackoffBase,
		BackoffMultiplier:          DefaultBackoffMultiplier,
		BackoffCap:                 DefaultBackoffCap,
		BackoffJitterRatio:         DefaultBackoffJitterRatio,
		BackoffJitterCap:           DefaultBackoffJitterCap,
		MaxResponseSnippetBytes:    DefaultMaxResponseSnippetBytes,
		ShutdownDrainTimeout:       DefaultShutdownDrainTimeout,
	}

	var err error
	if cfg.RedisDB, err = envInt("FERRY_REDIS_DB", cfg.RedisDB); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.SlowSQLThreshold, err = envDuration("FERRY_SLOW_SQL_THRESHOLD", cfg.SlowSQLThreshold); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.WorkerConcurrency, err = envInt("FERRY_WORKER_CONCURRENCY", cfg.WorkerConcurrency); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.ExecutionLockGrace, err = envDuration("FERRY_EXECUTION_LOCK_GRACE", cfg.ExecutionLockGrace); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.ExecutionLockFallbackDelay, err = envDuration("FERRY_EXECUTION_LOCK_FALLBACK_DELAY", cfg.ExecutionLockFallbackDelay); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.BackoffBase, err = envDuration("FERRY_BACKOFF_BASE", cfg.BackoffBase); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.BackoffMultiplier, err = envFloat64("FERRY_BACKOFF_MULTIPLIER", cfg.BackoffMultiplier); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.BackoffCap, err = envDuration("FERRY_BACKOFF_CAP", cfg.BackoffCap); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.BackoffJitterRatio, err = envFloat64("FERRY_BACKOFF_JITTER_RATIO", cfg.BackoffJitterRatio); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.BackoffJitterCap, err = envDuration("FERRY_BACKOFF_JITTER_CAP", cfg.BackoffJitterCap); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.MaxResponseSnippetBytes, err = envInt("FERRY_MAX_RESPONSE_SNIPPET_BYTES", cfg.MaxResponseSnippetBytes); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.ShutdownDrainTimeout, err = envDuration("FERRY_SHUTDOWN_DRAIN_TIMEOUT", cfg.ShutdownDrainTimeout); err != nil {
		return WorkerConfig{}, err
	}

	if err := cfg.validate(); err != nil {
		return WorkerConfig{}, err
	}
	return cfg, nil
}

func (c WorkerConfig) validate() error {
	if strings.TrimSpace(c.ProbeAddr) == "" {
		return fmt.Errorf("FERRY_WORKER_PROBE_ADDR must not be empty")
	}
	if strings.TrimSpace(c.MetricsAddr) == "" {
		return fmt.Errorf("FERRY_WORKER_METRICS_ADDR must not be empty")
	}
	if strings.TrimSpace(c.PostgresDSN) == "" {
		return fmt.Errorf("FERRY_PG_DSN must not be empty")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("FERRY_KAFKA_BROKERS must not be empty")
	}
	if strings.TrimSpace(c.KafkaReadyTopic) == "" {
		return fmt.Errorf("FERRY_KAFKA_READY_TOPIC must not be empty")
	}
	if strings.TrimSpace(c.KafkaGroupID) == "" {
		return fmt.Errorf("FERRY_KAFKA_GROUP_ID must not be empty")
	}
	if strings.TrimSpace(c.RedisAddr) == "" {
		return fmt.Errorf("FERRY_REDIS_ADDR must not be empty")
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("FERRY_REDIS_DB must be >= 0")
	}
	if c.SlowSQLThreshold < 0 {
		return fmt.Errorf("FERRY_SLOW_SQL_THRESHOLD must be >= 0")
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("FERRY_WORKER_CONCURRENCY must be > 0")
	}
	if c.ExecutionLockGrace <= 0 {
		return fmt.Errorf("FERRY_EXECUTION_LOCK_GRACE must be > 0")
	}
	if c.ExecutionLockFallbackDelay <= 0 {
		return fmt.Errorf("FERRY_EXECUTION_LOCK_FALLBACK_DELAY must be > 0")
	}
	// 环境变量层只做基础语法与零负值防呆；退避区间与组合关系由 domain.BackoffPolicy.Validate()
	// 在 worker.NewWorker 启动构造时统一拦截，避免两处校验规则漂移。
	if c.BackoffBase <= 0 {
		return fmt.Errorf("FERRY_BACKOFF_BASE must be > 0")
	}
	if c.BackoffCap <= 0 {
		return fmt.Errorf("FERRY_BACKOFF_CAP must be > 0")
	}
	if math.IsNaN(c.BackoffMultiplier) || math.IsInf(c.BackoffMultiplier, 0) || c.BackoffMultiplier <= 0 {
		return fmt.Errorf("FERRY_BACKOFF_MULTIPLIER must be a finite number > 0")
	}
	if math.IsNaN(c.BackoffJitterRatio) || math.IsInf(c.BackoffJitterRatio, 0) || c.BackoffJitterRatio < 0 {
		return fmt.Errorf("FERRY_BACKOFF_JITTER_RATIO must be a finite number >= 0")
	}
	if c.BackoffJitterCap < 0 {
		return fmt.Errorf("FERRY_BACKOFF_JITTER_CAP must be >= 0")
	}
	if c.MaxResponseSnippetBytes <= 0 {
		return fmt.Errorf("FERRY_MAX_RESPONSE_SNIPPET_BYTES must be > 0")
	}
	if c.ShutdownDrainTimeout <= 0 {
		return fmt.Errorf("FERRY_SHUTDOWN_DRAIN_TIMEOUT must be > 0")
	}
	return nil
}

// LoadReceiverConfig 解析并校验 chaos-receiver 的环境变量配置。
func LoadReceiverConfig() (ReceiverConfig, error) {
	cfg := ReceiverConfig{
		HTTPAddr:      envString("FERRY_RECEIVER_ADDR", ":8081"),
		SigningSecret: envString("FERRY_RECEIVER_SECRET", ""),
		DefaultStatus: 200,
		DefaultDelay:  0,
		LogLevel:      envString("FERRY_LOG_LEVEL", "info"),
	}

	var err error
	if cfg.DefaultStatus, err = envInt("FERRY_RECEIVER_DEFAULT_STATUS", cfg.DefaultStatus); err != nil {
		return ReceiverConfig{}, err
	}
	if cfg.DefaultDelay, err = envDuration("FERRY_RECEIVER_DEFAULT_DELAY", cfg.DefaultDelay); err != nil {
		return ReceiverConfig{}, err
	}

	if strings.TrimSpace(cfg.HTTPAddr) == "" {
		return ReceiverConfig{}, fmt.Errorf("FERRY_RECEIVER_ADDR must not be empty")
	}
	if cfg.DefaultStatus < minHTTPStatusCode || cfg.DefaultStatus > maxHTTPStatusCode {
		return ReceiverConfig{}, fmt.Errorf("FERRY_RECEIVER_DEFAULT_STATUS must be between %d and %d", minHTTPStatusCode, maxHTTPStatusCode)
	}
	if cfg.DefaultDelay < 0 {
		return ReceiverConfig{}, fmt.Errorf("FERRY_RECEIVER_DEFAULT_DELAY must be >= 0")
	}
	return cfg, nil
}

func envString(key, fallback string) string {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return ""
	}
	return trimmed
}

func envCSV(key string, fallback []string) []string {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parts := strings.Split(val, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envInt(key string, fallback int) (int, error) {
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func envInt32(key string, fallback int32) (int32, error) {
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(val), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return int32(parsed), nil
}

func envFloat64(key string, fallback float64) (float64, error) {
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}
