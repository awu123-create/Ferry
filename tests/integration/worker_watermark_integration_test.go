package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/httpclient"
	"github.com/awu123-create/ferry/internal/infra/pg"
	"github.com/awu123-create/ferry/internal/worker"
)

// transientGetTaskStore 包装真实 pg.Store：对预登记的 Task 首次 GetTask 注入瞬时错误，
// 模拟运行期 PG 抖动；后续读取全部透传真实存储。
type transientGetTaskStore struct {
	*pg.Store
	mu      sync.Mutex
	glitchy map[uuid.UUID]struct{}
}

func newTransientGetTaskStore(store *pg.Store) *transientGetTaskStore {
	return &transientGetTaskStore{Store: store, glitchy: make(map[uuid.UUID]struct{})}
}

func (s *transientGetTaskStore) failFirst(id uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.glitchy[id] = struct{}{}
}

func (s *transientGetTaskStore) GetTask(ctx context.Context, id uuid.UUID) (domain.Task, error) {
	s.mu.Lock()
	_, injected := s.glitchy[id]
	if injected {
		delete(s.glitchy, id)
	}
	s.mu.Unlock()
	if injected {
		return domain.Task{}, errors.New("simulated transient postgres glitch")
	}
	return s.Store.GetTask(ctx, id)
}

// committedGroupOffset 经 kadm 读取消费组在指定分区上的已提交位移。
func committedGroupOffset(t *testing.T, brokers []string, group, topic string) (int64, bool) {
	t.Helper()
	cli, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("create kadm client: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	offsets, err := kadm.NewClient(cli).FetchOffsets(ctx, group)
	if err != nil {
		return 0, false
	}
	resp, ok := offsets.Lookup(topic, 0)
	if !ok {
		return 0, false
	}
	return resp.At, true
}

// TestWorkerTransientErrorReleasesOffsetWatermarkIntegration 在单分区真实 Kafka 上验证：
// 第 1 条消息遭遇非停机瞬时报错后 Ack 释放 ReadyReader offsetTracker 队头槽位，
// 紧随其后的第 2 条正常消息仍能正常投递，且消费组位移推进到覆盖两条消息。
func TestWorkerTransientErrorReleasesOffsetWatermarkIntegration(t *testing.T) {
	h := newFlowHarnessWithOptions(t, domain.BackoffPolicy{}, 1)

	var hits sync.Map
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Store(r.Header.Get("X-Ferry-Task-ID"), struct{}{})
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(downstream.Close)

	ep := h.createEndpoint("watermark-ok", downstream.URL, "", 5000)

	// Relay 先启动：两条立即任务按 outbox 顺序进入同一分区，保证第 1 条先于第 2 条消费。
	h.relayRunner.start()
	glitchCode, glitchTask := h.createTaskWithDeliverAt(ep.ID, "watermark-glitch-1", nil)
	if glitchCode != http.StatusAccepted {
		t.Fatalf("expected 202 for glitch task, got %d", glitchCode)
	}
	okCode, okTask := h.createTaskWithDeliverAt(ep.ID, "watermark-ok-2", nil)
	if okCode != http.StatusAccepted {
		t.Fatalf("expected 202 for ok task, got %d", okCode)
	}

	// 等两条消息都已被 Relay 搬进 Kafka（outbox 行清空）后再启动消费端。
	db, err := sql.Open("pgx", h.pgDSN)
	if err != nil {
		t.Fatalf("open raw pg conn: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	waitUntil(t, 10*time.Second, "both outbox rows dispatched to kafka", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var remaining int
		if err := db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM outbox WHERE task_id IN ($1, $2)", glitchTask.ID, okTask.ID,
		).Scan(&remaining); err != nil {
			return false
		}
		return remaining == 0
	})

	// 预登记第 1 条消息的瞬时 GetTask 故障后启动自定义 Worker。
	tasks := newTransientGetTaskStore(h.pgStore)
	tasks.failFirst(glitchTask.ID)
	sender := httpclient.NewSender(1024)
	customWorker, err := worker.NewWorker(zap.NewNop(), h.reader, tasks, h.pgStore, h.redisCli, h.redisCli, sender, worker.Config{
		Concurrency:          8,
		LockGrace:            10 * time.Second,
		LockFallbackDelay:    500 * time.Millisecond,
		ShutdownDrainTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	workerRunner := &bgRunner{t: t, name: "Worker(transient store)", run: customWorker.Run, stopTimeout: 12 * time.Second}
	workerRunner.start()
	t.Cleanup(workerRunner.stop)

	// 第 1 条消息报错放行后，第 2 条仍正常投递成功。
	waitUntil(t, defaultIntegrationWaitTime, "second message delivered despite first-message glitch", func() bool {
		_, delivered := hits.Load(okTask.ID.String())
		return delivered
	})
	waitUntil(t, defaultIntegrationWaitTime, "second task reaches SUCCEEDED", func() bool {
		return h.getTask(okTask.ID).Status == string(domain.TaskStatusSucceeded)
	})

	// 第 1 条消息未发起 HTTP、保持 PENDING：报错仅上抛日志并释放水位，不误投递。
	if _, delivered := hits.Load(glitchTask.ID.String()); delivered {
		t.Fatal("expected glitch task not to reach downstream HTTP")
	}
	if got := h.getTask(glitchTask.ID).Status; got != string(domain.TaskStatusPending) {
		t.Fatalf("expected glitch task to stay PENDING, got %s", got)
	}

	// 消费组位移推进覆盖两条消息：证明报错消息的 Ack 已释放队头连续水位槽位。
	brokers := integrationKafkaBrokers(t)
	waitUntil(t, defaultIntegrationWaitTime, "consumer group offset covers both messages", func() bool {
		at, ok := committedGroupOffset(t, brokers, h.groupID, h.topic)
		return ok && at >= 2
	})
}
