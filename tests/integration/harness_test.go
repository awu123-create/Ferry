package integration_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/api"
	"github.com/awu123-create/ferry/internal/config"
	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/httpclient"
	"github.com/awu123-create/ferry/internal/infra/kafka"
	"github.com/awu123-create/ferry/internal/infra/pg"
	"github.com/awu123-create/ferry/internal/infra/redis"
	"github.com/awu123-create/ferry/internal/scheduler"
	"github.com/awu123-create/ferry/internal/worker"
)

const (
	defaultIntegrationPGDSN    = "postgres://ferry:ferry@localhost:5432/ferry?sslmode=disable"
	defaultIntegrationRedis    = "localhost:6379"
	defaultIntegrationRedisDB  = 15
	defaultIntegrationKafka    = "localhost:9092"
	defaultIntegrationWaitTime = 15 * time.Second
)

type bgRunner struct {
	t           *testing.T
	name        string
	run         func(context.Context) error
	stopTimeout time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan error
}

func (r *bgRunner) start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	r.cancel = cancel
	r.done = done
	go func() {
		done <- r.run(ctx)
	}()
}

func (r *bgRunner) triggerStop() chan error {
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.cancel = nil
	r.done = nil
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	return done
}

func (r *bgRunner) stop() {
	r.t.Helper()
	done := r.triggerStop()
	if done == nil {
		return
	}
	select {
	case err := <-done:
		if err != nil {
			r.t.Errorf("%s exited with error: %v", r.name, err)
		}
	case <-time.After(r.stopTimeout):
		r.t.Errorf("timed out waiting for %s to stop", r.name)
	}
}

type flowHarness struct {
	t       *testing.T
	pgStore *pg.Store
	// pgDSN 是隔离库的直连 DSN，供用例以 database/sql 直查底层表做精确断言。
	pgDSN string
	// topic 与 groupID 记录本 harness 的 Kafka 就绪 Topic 与消费组，供用例经 kadm 校验消费组位移。
	topic    string
	groupID  string
	redisCli *redis.Client
	// rawRedis 是测试专用的裸 go-redis 连接（同一地址、密码与 DB 15），
	// 供用例直接读改延迟池、租约与服务器时钟；生产适配器不再暴露底层客户端。
	rawRedis *goredis.Client
	producer *kafka.ReadyProducer
	reader   *kafka.ReadyReader
	handler  *api.Handler
	apiSrv   *httptest.Server
	worker   *worker.Worker

	relayRunner      *bgRunner
	forwarderRunner  *bgRunner
	workerRunner     *bgRunner
	reconcilerRunner *bgRunner
}

func newFlowHarness(t *testing.T) *flowHarness {
	t.Helper()
	return newFlowHarnessWithOptions(t, domain.BackoffPolicy{}, 2)
}

func newFlowHarnessWithBackoff(t *testing.T, backoff domain.BackoffPolicy) *flowHarness {
	t.Helper()
	return newFlowHarnessWithOptions(t, backoff, 2)
}

// newFlowHarnessWithOptions 按指定就绪 Topic 分区数构造 harness；单分区用例依赖同分区内严格有序。
func newFlowHarnessWithOptions(t *testing.T, backoff domain.BackoffPolicy, partitions int32) *flowHarness {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping end-to-end integration test in -short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 按 LIFO 逆序逐项注册清理：后启动的组件先停，最后清理并销毁临时库。
	pgStore, pgDSN, cleanupPG := openIsolatedPG(t, ctx)
	t.Cleanup(cleanupPG)

	redisAddr, redisPassword, redisDB := resolveIntegrationRedisEnv(t)
	redisCli, err := redis.New(ctx, redisAddr, redisPassword, redisDB)
	if err != nil {
		t.Fatalf("connect test redis %s db=%d (run `make up` first): %v", redisAddr, redisDB, err)
	}

	// 测试专用裸 go-redis 连接：与生产适配器同地址同库，仅供用例直连读改底层键。
	rawRedis := goredis.NewClient(&goredis.Options{
		Addr:     redisAddr,
		Password: redisPassword,
		DB:       redisDB,
	})
	if err := rawRedis.Ping(ctx).Err(); err != nil {
		_ = redisCli.Close()
		_ = rawRedis.Close()
		t.Fatalf("ping test raw redis %s db=%d: %v", redisAddr, redisDB, err)
	}
	t.Cleanup(func() {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rawRedis.FlushDB(flushCtx).Err()
		cancelFlush()
		_ = redisCli.Close()
		_ = rawRedis.Close()
	})
	if err := rawRedis.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush integration redis db failed: %v", err)
	}

	brokers := integrationKafkaBrokers(t)
	topic := fmt.Sprintf("ferry.it.ready.%s", uuid.NewString()[:8])
	groupID := fmt.Sprintf("ferry-it-worker-%s", uuid.NewString()[:8])

	producer, err := kafka.NewReadyProducer(brokers, topic, 10*time.Second)
	if err != nil {
		t.Fatalf("NewReadyProducer failed: %v", err)
	}
	t.Cleanup(producer.Close)

	if err := producer.Ping(ctx); err != nil {
		t.Fatalf("connect test kafka %v (run `make up` first): %v", brokers, err)
	}
	if err := producer.EnsureTopic(ctx, partitions); err != nil {
		t.Fatalf("EnsureTopic %s failed: %v", topic, err)
	}
	t.Cleanup(func() {
		deleteKafkaTopic(brokers, topic)
	})

	reader, err := kafka.NewReadyReader(brokers, topic, groupID)
	if err != nil {
		t.Fatalf("NewReadyReader failed: %v", err)
	}
	t.Cleanup(reader.Close)

	log := zap.NewNop()
	handler, err := api.NewHandler(
		log,
		pgStore,
		pgStore,
		redisCli,
		redisCli,
		[]api.ReadinessCheck{
			{Name: "postgres", Probe: pgStore, Critical: true},
			{Name: "kafka", Probe: producer, Critical: false},
			{Name: "redis", Probe: redisCli, Critical: false},
		},
		api.HandlerConfig{
			DefaultMaxAttempts: config.DefaultMaxAttempts,
			DefaultTaskWindow:  config.DefaultTaskWindow,
			MaxPayloadBytes:    1 << 20,
			CancelLockTTL:      10 * time.Second,
		},
	)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	apiSrv := httptest.NewServer(handler)
	t.Cleanup(apiSrv.Close)

	relay, err := scheduler.NewOutboxRelay(log, pgStore, producer, redisCli, scheduler.OutboxRelayConfig{
		BatchSize:       50,
		PollInterval:    100 * time.Millisecond,
		BatchTimeout:    5 * time.Second,
		ErrorBackoffCap: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewOutboxRelay failed: %v", err)
	}

	forwarder, err := scheduler.NewDelayedForwarder(log, redisCli, producer, scheduler.DelayedForwarderConfig{
		BatchSize:       50,
		PollInterval:    50 * time.Millisecond,
		LeaseTTL:        30 * time.Second,
		ErrorBackoffCap: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDelayedForwarder failed: %v", err)
	}

	reconciler, err := scheduler.NewReconciler(log, pgStore, redisCli, scheduler.ReconcilerConfig{
		Interval:        100 * time.Millisecond,
		Grace:           50 * time.Millisecond,
		BatchSize:       2,
		ErrorBackoffCap: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewReconciler failed: %v", err)
	}

	sender := httpclient.NewSender(1024)
	w, err := worker.NewWorker(log, reader, pgStore, pgStore, redisCli, redisCli, sender, worker.Config{
		Concurrency:          8,
		LockGrace:            10 * time.Second,
		LockFallbackDelay:    500 * time.Millisecond,
		Backoff:              backoff,
		ShutdownDrainTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	h := &flowHarness{
		t:                t,
		pgStore:          pgStore,
		pgDSN:            pgDSN,
		topic:            topic,
		groupID:          groupID,
		redisCli:         redisCli,
		rawRedis:         rawRedis,
		producer:         producer,
		reader:           reader,
		handler:          handler,
		apiSrv:           apiSrv,
		worker:           w,
		relayRunner:      &bgRunner{t: t, name: "OutboxRelay", run: relay.Run, stopTimeout: 5 * time.Second},
		forwarderRunner:  &bgRunner{t: t, name: "DelayedForwarder", run: forwarder.Run, stopTimeout: 5 * time.Second},
		workerRunner:     &bgRunner{t: t, name: "Worker", run: w.Run, stopTimeout: 12 * time.Second},
		reconcilerRunner: &bgRunner{t: t, name: "Reconciler", run: reconciler.Run, stopTimeout: 5 * time.Second},
	}

	t.Cleanup(func() {
		h.workerRunner.stop()
		h.reconcilerRunner.stop()
		h.forwarderRunner.stop()
		h.relayRunner.stop()
	})
	return h
}

// startReconciler 以测试自定义 ReconcilerConfig 构造并启动一个独立对账协程，
// 注册 t.Cleanup 保证先于 harness 主清理链停止。
func (h *flowHarness) startReconciler(cfg scheduler.ReconcilerConfig) *bgRunner {
	h.t.Helper()
	reconciler, err := scheduler.NewReconciler(zap.NewNop(), h.pgStore, h.redisCli, cfg)
	if err != nil {
		h.t.Fatalf("NewReconciler(custom cfg) failed: %v", err)
	}
	runner := &bgRunner{t: h.t, name: "Reconciler(custom)", run: reconciler.Run, stopTimeout: 5 * time.Second}
	runner.start()
	h.t.Cleanup(runner.stop)
	return runner
}

func (h *flowHarness) doJSON(method, path string, body []byte, headers map[string]string) (int, []byte) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, h.apiSrv.URL+path, reader)
	if err != nil {
		h.t.Fatalf("build request %s %s: %v", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("http %s %s failed: %v", method, path, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		h.t.Fatalf("read response %s %s: %v", method, path, err)
	}
	return resp.StatusCode, raw
}

type endpointResp struct {
	ID               uuid.UUID `json:"id"`
	Name             string    `json:"name"`
	TargetURL        string    `json:"target_url"`
	HasSigningSecret bool      `json:"has_signing_secret"`
}

type taskResp struct {
	ID            uuid.UUID      `json:"id"`
	EndpointID    uuid.UUID      `json:"endpoint_id"`
	Payload       jsontext.Value `json:"payload"`
	PayloadSHA256 string         `json:"payload_sha256"`
	Status        string         `json:"status"`
	Attempt       int            `json:"attempt"`
	ReplayCount   int            `json:"replay_count"`
	LastError     string         `json:"last_error"`
}

type tasksListResp struct {
	Items []taskResp `json:"items"`
}

type attemptResp struct {
	HTTPStatus  int    `json:"http_status"`
	ErrorKind   string `json:"error_kind"`
	AttemptNo   int    `json:"attempt_no"`
	ReplayCount int    `json:"replay_count"`
}

type attemptsListResp struct {
	Items []attemptResp `json:"items"`
}

func (h *flowHarness) createEndpoint(name, targetURL, signingSecret string, timeoutMs int) endpointResp {
	h.t.Helper()
	payload := map[string]any{
		"name":           name,
		"target_url":     targetURL,
		"signing_secret": signingSecret,
	}
	if timeoutMs > 0 {
		payload["timeout_ms"] = timeoutMs
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		h.t.Fatalf("marshal endpoint: %v", err)
	}
	status, body := h.doJSON(http.MethodPost, "/v1/endpoints", raw, nil)
	if status != http.StatusCreated {
		h.t.Fatalf("create endpoint expected 201, got %d: %s", status, body)
	}
	var ep endpointResp
	if err := json.Unmarshal(body, &ep); err != nil {
		h.t.Fatalf("decode endpoint response: %v", err)
	}
	return ep
}

func (h *flowHarness) getTask(id uuid.UUID) taskResp {
	h.t.Helper()
	status, body := h.doJSON(http.MethodGet, "/v1/tasks/"+id.String(), nil, nil)
	if status != http.StatusOK {
		h.t.Fatalf("get task %s expected 200, got %d: %s", id, status, body)
	}
	var out taskResp
	if err := json.Unmarshal(body, &out); err != nil {
		h.t.Fatalf("decode task response: %v", err)
	}
	return out
}

func (h *flowHarness) listAttempts(id uuid.UUID) []attemptResp {
	h.t.Helper()
	status, body := h.doJSON(http.MethodGet, "/v1/tasks/"+id.String()+"/attempts", nil, nil)
	if status != http.StatusOK {
		h.t.Fatalf("list attempts %s expected 200, got %d: %s", id, status, body)
	}
	var out attemptsListResp
	if err := json.Unmarshal(body, &out); err != nil {
		h.t.Fatalf("decode attempts response: %v", err)
	}
	return out.Items
}

func (h *flowHarness) listTasks(rawQuery string) []taskResp {
	h.t.Helper()
	status, body := h.doJSON(http.MethodGet, "/v1/tasks?"+rawQuery, nil, nil)
	if status != http.StatusOK {
		h.t.Fatalf("list tasks %q expected 200, got %d: %s", rawQuery, status, body)
	}
	var out tasksListResp
	if err := json.Unmarshal(body, &out); err != nil {
		h.t.Fatalf("decode tasks list response: %v", err)
	}
	return out.Items
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func openIsolatedPG(t *testing.T, ctx context.Context) (*pg.Store, string, func()) {
	t.Helper()
	baseDSN := strings.TrimSpace(os.Getenv("FERRY_TEST_PG_DSN"))
	if baseDSN == "" {
		baseDSN = defaultIntegrationPGDSN
	}

	adminDB, err := sql.Open("pgx", baseDSN)
	if err != nil {
		t.Fatalf("open admin postgres: %v", err)
	}
	if err := adminDB.PingContext(ctx); err != nil {
		_ = adminDB.Close()
		t.Fatalf("connect test postgres (run `make up` first): %v", err)
	}

	dbName := fmt.Sprintf("ferry_it_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE "+dbName); err != nil {
		_ = adminDB.Close()
		t.Fatalf("create isolated db %s: %v", dbName, err)
	}

	parsed, err := url.Parse(baseDSN)
	if err != nil {
		dropPGDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("parse postgres DSN: %v", err)
	}
	parsed.Path = "/" + dbName

	store, err := pg.Open(ctx, parsed.String(), nil)
	if err != nil {
		dropPGDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("open pg.Store: %v", err)
	}
	if err := store.RunMigrations(ctx); err != nil {
		_ = store.Close()
		dropPGDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("run migrations: %v", err)
	}

	return store, parsed.String(), func() {
		_ = store.Close()
		dropPGDatabase(adminDB, dbName)
		_ = adminDB.Close()
	}
}

func dropPGDatabase(adminDB *sql.DB, dbName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = adminDB.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
}

func resolveIntegrationRedisEnv(t *testing.T) (addr, password string, db int) {
	t.Helper()
	addr = strings.TrimSpace(os.Getenv("FERRY_TEST_REDIS_ADDR"))
	if addr == "" {
		addr = defaultIntegrationRedis
	}
	password = os.Getenv("FERRY_TEST_REDIS_PASSWORD")
	db = defaultIntegrationRedisDB
	if raw := strings.TrimSpace(os.Getenv("FERRY_TEST_REDIS_DB")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("invalid FERRY_TEST_REDIS_DB %q: %v", raw, err)
		}
		db = parsed
	}
	return addr, password, db
}

// openIntegrationRedis 打开一条独立的生产 *redis.Client 连接，供故障注入用例主动 Close 模拟不可用。
func openIntegrationRedis(t *testing.T, ctx context.Context) *redis.Client {
	t.Helper()
	addr, password, db := resolveIntegrationRedisEnv(t)
	cli, err := redis.New(ctx, addr, password, db)
	if err != nil {
		t.Fatalf("connect test redis %s db=%d (run `make up` first): %v", addr, db, err)
	}
	return cli
}

func integrationKafkaBrokers(t *testing.T) []string {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("FERRY_TEST_KAFKA_BROKERS"))
	if raw == "" {
		return []string{defaultIntegrationKafka}
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		t.Fatal("FERRY_TEST_KAFKA_BROKERS parsed empty broker list")
	}
	return out
}

func deleteKafkaTopic(brokers []string, topic string) {
	cli, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = kadm.NewClient(cli).DeleteTopics(ctx, topic)
}
