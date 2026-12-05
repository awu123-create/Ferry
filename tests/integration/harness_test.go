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

// snapshotTask 读取任务的持久化快照（状态、尝试计数与完成时间），用于对照终态是否分毫未动。
func (h *flowHarness) snapshotTask(id uuid.UUID) domain.Task {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	task, err := h.pgStore.GetTask(ctx, id)
	if err != nil {
		h.t.Fatalf("GetTask(%s) failed: %v", id, err)
	}
	return task
}

// recordedDelivery 逐笔记录下游靶场收到的一次投递请求：到达时刻按接收顺序追加，
// 原始 []byte 报文、完整 Header、HMAC 验签结果与 X-Ferry-Attempt 全部留存供账本断言。
type recordedDelivery struct {
	TaskID         uuid.UUID
	AttemptNo      int
	RawBody        []byte
	Header         http.Header
	SignatureValid bool
	ReceivedAt     time.Time
}

// deliveryRecorder 线程安全的按序逐笔记录下游靶场。
// respond 钩子按本次记录与原始请求决定响应（如慢路径先睡后 200、合同路径恒 400）；为 nil 时统一返回 200。
type deliveryRecorder struct {
	mu            sync.Mutex
	deliveries    []recordedDelivery
	signingSecret string
	respond       func(rec recordedDelivery, r *http.Request, w http.ResponseWriter)
}

func newDeliveryRecorder(signingSecret string) *deliveryRecorder {
	return &deliveryRecorder{signingSecret: signingSecret}
}

// Handler 返回可直接挂到 httptest.Server 的靶场入口。
func (r *deliveryRecorder) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		taskID, idErr := uuid.Parse(req.Header.Get("X-Ferry-Task-ID"))
		if idErr != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		attempt, _ := strconv.Atoi(req.Header.Get("X-Ferry-Attempt"))
		ts, _ := strconv.ParseInt(req.Header.Get("X-Ferry-Timestamp"), 10, 64)
		signatureValid := false
		if r.signingSecret != "" {
			signatureValid = domain.VerifyPayloadSignature(r.signingSecret, req.Header.Get("X-Ferry-Signature"), ts, body)
		}

		rec := recordedDelivery{
			TaskID:         taskID,
			AttemptNo:      attempt,
			RawBody:        body,
			Header:         req.Header.Clone(),
			SignatureValid: signatureValid,
			ReceivedAt:     time.Now().UTC(),
		}
		r.mu.Lock()
		r.deliveries = append(r.deliveries, rec)
		r.mu.Unlock()

		if r.respond != nil {
			r.respond(rec, req, w)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// hits 返回指定任务在靶场的命中次数。
func (r *deliveryRecorder) hits(taskID uuid.UUID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, d := range r.deliveries {
		if d.TaskID == taskID {
			count++
		}
	}
	return count
}

// deliveriesFor 按接收顺序返回指定任务的全部靶场命中快照。
func (r *deliveryRecorder) deliveriesFor(taskID uuid.UUID) []recordedDelivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []recordedDelivery
	for _, d := range r.deliveries {
		if d.TaskID == taskID {
			out = append(out, d)
		}
	}
	return out
}

// assertTaskFidelity 逐笔校验指定任务的靶场保真：原始 JSON 字节与落盘载荷逐字节相等、
// HMAC-SHA256 签名 100% 合法（配置密钥的靶场）、X-Ferry-Task-ID 与 X-Ferry-Attempt 系统头齐全。
func (r *deliveryRecorder) assertTaskFidelity(t *testing.T, task domain.Task) {
	t.Helper()
	for _, d := range r.deliveriesFor(task.ID) {
		if d.TaskID != task.ID {
			t.Fatalf("delivery record task id mismatch: got %s want %s", d.TaskID, task.ID)
		}
		if !bytes.Equal(d.RawBody, task.Payload) {
			t.Fatalf("task %s attempt %d raw payload bytes drifted: got %q want %q", task.ID, d.AttemptNo, d.RawBody, task.Payload)
		}
		if r.signingSecret != "" && !d.SignatureValid {
			t.Fatalf("task %s attempt %d HMAC signature verification failed", task.ID, d.AttemptNo)
		}
		if d.Header.Get("X-Ferry-Task-ID") != task.ID.String() || d.Header.Get("X-Ferry-Attempt") == "" {
			t.Fatalf("task %s attempt %d missing X-Ferry system headers: %v", task.ID, d.AttemptNo, d.Header)
		}
	}
}

// openRawPG 打开测试隔离库的 database/sql 直连，供窄列 SQL 断言；t.Cleanup 负责关闭。
func (h *flowHarness) openRawPG(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", h.pgDSN)
	if err != nil {
		t.Fatalf("open raw pg conn: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// assertQuiesced 校验静止收敛不变量：带超时条件轮询确认无滞留活跃任务（PENDING/RETRYING 为 0）、
// PG outbox == 0、Redis ferry:delayed 与 ferry:delayed:lease 基数 == 0、无残留执行锁。
// 停止新任务写入后调用：Reconciler 周期对账会把任何遗漏任务补回延迟池再消费，轮询窗口需覆盖
// next_run_at + ReconcileGrace 与遗留执行锁 TTL 的自然过期。只查 ID/状态/时间/计数窄列，
// 不轮询读取 payload/headers 大字段。
func (h *flowHarness) assertQuiesced(t *testing.T, timeout time.Duration) {
	t.Helper()
	db := h.openRawPG(t)

	waitUntil(t, timeout, "cluster quiesces with zero residue", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		var active, outboxRows int
		if err := db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM tasks WHERE status IN ('PENDING','RETRYING')",
		).Scan(&active); err != nil {
			return false
		}
		if active > 0 {
			return false
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox").Scan(&outboxRows); err != nil {
			return false
		}
		if outboxRows > 0 {
			return false
		}

		if h.rawRedis.ZCard(ctx, "ferry:delayed").Val() != 0 {
			return false
		}
		if h.rawRedis.HLen(ctx, "ferry:delayed:lease").Val() != 0 {
			return false
		}
		lockKeys, err := h.rawRedis.Keys(ctx, "ferry:lock:task:*").Result()
		if err != nil || len(lockKeys) != 0 {
			return false
		}
		return true
	})
}

// attemptAuditRow 是 task_attempts 的窄列投影，供账本断言按轮次与序号核对。
type attemptAuditRow struct {
	ReplayCount int
	AttemptNo   int
	CreatedAt   time.Time
}

func (h *flowHarness) attemptRows(t *testing.T, db *sql.DB, taskID uuid.UUID) []attemptAuditRow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx,
		"SELECT replay_count, attempt_no, created_at FROM task_attempts WHERE task_id = $1 ORDER BY created_at ASC, id ASC",
		taskID,
	)
	if err != nil {
		t.Fatalf("query task_attempts for %s: %v", taskID, err)
	}
	defer func() {
		_ = rows.Close()
	}()
	var out []attemptAuditRow
	for rows.Next() {
		var row attemptAuditRow
		if err := rows.Scan(&row.ReplayCount, &row.AttemptNo, &row.CreatedAt); err != nil {
			t.Fatalf("scan task_attempts row for %s: %v", taskID, err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate task_attempts rows for %s: %v", taskID, err)
	}
	return out
}

// assertTaskFrozen 校验终态全字段不可逆：status / completed_at / attempt / replay_count /
// next_run_at / last_error 落盘快照永不回退（对账、重投或并发取消都不得改写终态）。
func assertTaskFrozen(t *testing.T, name string, snap, cur domain.Task) {
	t.Helper()
	if cur.Status != snap.Status {
		t.Fatalf("%s status regressed: got %s want %s", name, cur.Status, snap.Status)
	}
	if cur.Attempt != snap.Attempt {
		t.Fatalf("%s attempt changed: got %d want %d", name, cur.Attempt, snap.Attempt)
	}
	if cur.ReplayCount != snap.ReplayCount {
		t.Fatalf("%s replay_count changed: got %d want %d", name, cur.ReplayCount, snap.ReplayCount)
	}
	if !cur.NextRunAt.Equal(snap.NextRunAt) {
		t.Fatalf("%s next_run_at changed: got %v want %v", name, cur.NextRunAt, snap.NextRunAt)
	}
	if cur.LastError != snap.LastError {
		t.Fatalf("%s last_error changed: got %q want %q", name, cur.LastError, snap.LastError)
	}
	if (snap.CompletedAt == nil) != (cur.CompletedAt == nil) {
		t.Fatalf("%s completed_at presence changed: snap=%v cur=%v", name, snap.CompletedAt, cur.CompletedAt)
	}
	if snap.CompletedAt != nil && !cur.CompletedAt.Equal(*snap.CompletedAt) {
		t.Fatalf("%s completed_at changed: got %v want %v", name, *cur.CompletedAt, *snap.CompletedAt)
	}
}

// assertLayerOneAttemptBounds 第一层账本底线：task_attempts 每行满足
// 1 <= attempt_no <= max_attempts（允许脑裂同号重复，主表同版本 CAS 至多生效一次）。
func assertLayerOneAttemptBounds(t *testing.T, task domain.Task, rows []attemptAuditRow) {
	t.Helper()
	for _, row := range rows {
		if row.AttemptNo < 1 || row.AttemptNo > task.MaxAttempts {
			t.Fatalf("task %s has attempt row out of bounds: replay=%d attempt_no=%d max=%d",
				task.ID, row.ReplayCount, row.AttemptNo, task.MaxAttempts)
		}
	}
}

// arrivalGate 是第二层确定性对账的单次到达门禁：该次投递不得早于 NotBefore - Tolerance。
type arrivalGate struct {
	NotBefore time.Time
	Tolerance time.Duration
}

// assertDeterministicLedger 第二层（无故障确定性路径）精确对账：
// 靶场命中数 == task_attempts 行数，末轮命中数 == task.attempt；
// 按 replay_count 分轮（轮次从 0 连续递增），单轮 attempt_no 按 1..N 严格连续无重号，
// 每轮命中按接收顺序与该轮投递逐一对齐；第 i 次命中（全局按接收顺序）不早于 gates[i] 门禁。
func (h *flowHarness) assertDeterministicLedger(t *testing.T, rec *deliveryRecorder, db *sql.DB, taskID uuid.UUID, gates []arrivalGate) {
	t.Helper()
	task := h.snapshotTask(taskID)
	rows := h.attemptRows(t, db, taskID)
	deliveries := rec.deliveriesFor(taskID)

	if hits := len(deliveries); hits != len(rows) {
		t.Fatalf("task %s ledger mismatch: hits=%d attempts=%d", taskID, hits, len(rows))
	}

	// 按 replay_count 分轮；轮内行按 created_at 升序即投递顺序，attempt_no 严格 1..N 无重号。
	rounds := make(map[int][]attemptAuditRow)
	var maxRound int
	for _, row := range rows {
		rounds[row.ReplayCount] = append(rounds[row.ReplayCount], row)
		maxRound = max(maxRound, row.ReplayCount)
	}
	if len(rounds) != maxRound+1 {
		t.Fatalf("task %s replay rounds not consecutive: %v", taskID, rounds)
	}

	// 每轮命中按接收顺序与该轮 attempt 行逐一对齐：每轮 hits == rows，末轮另核 task.attempt。
	var hitIdx int
	for round := range maxRound + 1 {
		roundRows := rounds[round]
		for i, row := range roundRows {
			if row.AttemptNo != i+1 {
				t.Fatalf("task %s round %d attempt_no sequence broken at index %d: %v", taskID, round, i, roundRows)
			}
		}
		for i, row := range roundRows {
			if d := deliveries[hitIdx+i]; d.AttemptNo != row.AttemptNo {
				t.Fatalf("task %s round %d delivery %d attempt header mismatch: got %d want %d", taskID, round, i, d.AttemptNo, row.AttemptNo)
			}
		}
		if round == task.ReplayCount && len(roundRows) != task.Attempt {
			t.Fatalf("task %s final round ledger mismatch: round hits=%d task.attempt=%d", taskID, len(roundRows), task.Attempt)
		}
		hitIdx += len(roundRows)
	}

	if len(gates) != len(deliveries) {
		t.Fatalf("task %s provided %d arrival gates for %d deliveries", taskID, len(gates), len(deliveries))
	}
	for i, gate := range gates {
		if deliveries[i].ReceivedAt.Before(gate.NotBefore.Add(-gate.Tolerance)) {
			t.Fatalf("task %s delivery %d arrived %v before gate notBefore=%v (tolerance %v)",
				taskID, i, gate.NotBefore.Sub(deliveries[i].ReceivedAt), gate.NotBefore, gate.Tolerance)
		}
	}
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
