package integration_test

import (
	"context"
	"encoding/json/v2"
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
	"github.com/awu123-create/ferry/internal/infra/kafka"
	"github.com/awu123-create/ferry/internal/worker"
)

// groupAssignment 快照记录消费组的协调器状态、成员数与每个成员在本 Topic 上被分配的分区数。
type groupAssignment struct {
	state      string
	members    int
	partitions map[string]int
}

// fetchGroupAssignment 经 kadm DescribeGroups 读取消费组的当前成员分区分配。
// 注意：Worker.Ready() 在首次 Poll 前即置真，不能代表消费组已完成分区分配；
// 重平衡断言必须以协调器视角的成员分配为准。
func fetchGroupAssignment(t *testing.T, brokers []string, group, topic string) groupAssignment {
	t.Helper()
	cli, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("create kadm client: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	groups, err := kadm.NewClient(cli).DescribeGroups(ctx, group)
	if err != nil {
		return groupAssignment{}
	}
	g, ok := groups[group]
	if !ok || g.Err != nil {
		return groupAssignment{}
	}

	assignment := groupAssignment{state: g.State, members: len(g.Members), partitions: make(map[string]int)}
	for _, m := range g.Members {
		if c, consumerOK := m.Assigned.AsConsumer(); consumerOK {
			for _, tp := range c.Topics {
				if tp.Topic == topic {
					assignment.partitions[m.MemberID] = len(tp.Partitions)
				}
			}
		}
	}
	return assignment
}

// waitGroupAssignment 轮询等待消费组成员分区分配满足校验条件。
func waitGroupAssignment(t *testing.T, brokers []string, group, topic string, cond func(groupAssignment) bool, desc string) {
	t.Helper()
	waitUntil(t, 15*time.Second, desc, func() bool {
		return cond(fetchGroupAssignment(t, brokers, group, topic))
	})
}

// assertGroupWatermarksCaughtUp 校验消费组在全部分区上的已提交水位追平 Log End Offset：
// 连续完成水位正常提交、无未确认残留消息。
func assertGroupWatermarksCaughtUp(t *testing.T, brokers []string, group, topic string, partitions int32) {
	t.Helper()
	waitUntil(t, 15*time.Second, "consumer group committed watermarks catch up with end offsets", func() bool {
		cli, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return false
		}
		defer cli.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		adm := kadm.NewClient(cli)

		committed, err := adm.FetchOffsets(ctx, group)
		if err != nil {
			return false
		}
		end, err := adm.ListEndOffsets(ctx, topic)
		if err != nil {
			return false
		}
		for p := range partitions {
			endOffset, ok := end.Lookup(topic, p)
			if !ok || endOffset.Err != nil {
				return false
			}
			committedAt := int64(0)
			if resp, ok := committed.Lookup(topic, p); ok && resp.Err == nil {
				committedAt = resp.At
			}
			if endOffset.Offset-committedAt != 0 {
				return false
			}
		}
		return true
	})
}

// TestRebalanceDualWorkerSlowInFlightIntegration：多分区 Topic 下共享同一消费组的两个独立
// ReadyReader + Worker 先经 kadm 确认分区分配稳定双活；慢请求仍在途时停止 Worker 1 触发
// CooperativeSticky 分区撤销与重分配，继续投递第二批任务 -> 全部任务零丢单收敛 SUCCEEDED、
// 连续水位追平 Log End Offset，静止收敛通过；第二批（单消费者确定性路径）另做精确账本对账。
func TestRebalanceDualWorkerSlowInFlightIntegration(t *testing.T) {
	// 慢端点与快端点按路径天然区分（无先建单后登记 ID 的竞态）；/hold 请求到达即计数，
	// 并被栅栏挂起直到主协程完成成员离组，确保分区撤销发生时慢请求 100% 仍在途。
	slowArrived := make(chan struct{}, 4)
	release := make(chan struct{})
	rec := newDeliveryRecorder("")
	rec.respond = func(_ recordedDelivery, req *http.Request, w http.ResponseWriter) {
		if req.URL.Path == "/hold" {
			select {
			case slowArrived <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-req.Context().Done():
			}
		}
		w.WriteHeader(http.StatusOK)
	}
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarnessWithOptions(t, domain.BackoffPolicy{}, 4)
	epSlow := h.createEndpoint("rebalance-dual-slow", downstream.URL+"/hold", "", 5000)
	epNormal := h.createEndpoint("rebalance-dual-normal", downstream.URL+"/fast", "", 5000)

	reader2, err := kafka.NewReadyReader(integrationKafkaBrokers(t), h.topic, h.groupID)
	if err != nil {
		t.Fatalf("NewReadyReader(second member) failed: %v", err)
	}
	t.Cleanup(reader2.Close)
	worker2, err := worker.NewWorker(zap.NewNop(), reader2, h.pgStore, h.pgStore, h.redisCli, h.redisCli, httpclient.NewSender(1024), worker.Config{
		Concurrency:          8,
		LockGrace:            10 * time.Second,
		LockFallbackDelay:    500 * time.Millisecond,
		ShutdownDrainTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewWorker(second member) failed: %v", err)
	}
	worker2Runner := &bgRunner{t: t, name: "Worker(second member)", run: worker2.Run, stopTimeout: 12 * time.Second}

	h.relayRunner.start()
	h.forwarderRunner.start()
	h.workerRunner.start()
	worker2Runner.start()
	t.Cleanup(worker2Runner.stop)

	brokers := integrationKafkaBrokers(t)
	waitGroupAssignment(t, brokers, h.groupID, h.topic, func(a groupAssignment) bool {
		if a.state != "Stable" || a.members != 2 || len(a.partitions) != 2 {
			return false
		}
		for _, count := range a.partitions {
			if count < 1 {
				return false
			}
		}
		return true
	}, "consumer group reaches stable dual-worker partition assignment")

	// 第一批：4 条慢响应在途请求 + 4 条普通请求，分散到 4 个分区。
	var batch1 []taskResp
	for i := range 4 {
		code, task := h.createTaskWithDeliverAt(epSlow.ID, "rebalance-slow-"+string(rune('a'+i)), nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for slow task %d, got %d", i, code)
		}
		batch1 = append(batch1, task)
	}
	for i := range 4 {
		code, task := h.createTaskWithDeliverAt(epNormal.ID, "rebalance-normal-"+string(rune('a'+i)), nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for normal task %d, got %d", i, code)
		}
		batch1 = append(batch1, task)
	}

	// 慢请求已到达下游并被栅栏挂起时让 Worker 1 成员退出消费组：先取消 Run 触发停机排空（在途协程继续收尾），
	// 再硬关闭其底层消费客户端，消费组立刻发起 CooperativeSticky 分区撤销与重分配——
	// 撤销发生时 Worker 1 的慢请求仍挂在栅栏上，未提交位移交由 Worker 2 重投。
	waitUntil(t, defaultIntegrationWaitTime, "slow requests are in flight at downstream", func() bool {
		return len(slowArrived) >= 2
	})
	worker1Done := h.workerRunner.triggerStop()
	h.reader.Close()
	// 成员离组与分区撤销已在途慢请求挂起期间完成，现在放行栅栏让慢请求收尾。
	close(release)

	// Worker 1 的分区全部重分配给 Worker 2：单成员独占 4 分区。
	waitGroupAssignment(t, brokers, h.groupID, h.topic, func(a groupAssignment) bool {
		return a.state == "Stable" && a.members == 1 && a.partitions[soleMember(a)] == 4
	}, "revoked partitions fully reassigned to the surviving worker")

	select {
	case err := <-worker1Done:
		if err != nil {
			t.Fatalf("worker 1 exited with error: %v", err)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("timed out waiting for worker 1 to drain and stop")
	}

	// 第二批：重分配完成后继续投递 4 条普通任务。
	var batch2 []taskResp
	var batch2Gates []arrivalGate
	for i := range 4 {
		createdBefore := time.Now().UTC()
		code, task := h.createTaskWithDeliverAt(epNormal.ID, "rebalance-batch2-"+string(rune('a'+i)), nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for batch2 task %d, got %d", i, code)
		}
		batch2 = append(batch2, task)
		batch2Gates = append(batch2Gates, arrivalGate{NotBefore: createdBefore, Tolerance: domain.EarlyArrivalClockSkewTolerance})
	}

	for _, task := range append(append([]taskResp(nil), batch1...), batch2...) {
		waitTask := task
		waitUntil(t, defaultIntegrationWaitTime, "task survives rebalance to SUCCEEDED", func() bool {
			return h.getTask(waitTask.ID).Status == string(domain.TaskStatusSucceeded)
		})
	}

	db := h.openRawPG(t)
	// 第一批：重平衡在途可能触发 At-Least-Once 重投，只做第一层账本校验。
	for _, task := range batch1 {
		final := h.snapshotTask(task.ID)
		if hits := rec.hits(task.ID); hits < 1 {
			t.Fatalf("batch1 task %s expected downstream hits >= 1, got %d", task.ID, hits)
		}
		rows := h.attemptRows(t, db, task.ID)
		if len(rows) != final.Attempt {
			t.Fatalf("batch1 task %s attempts out of sync: rows=%d task.attempt=%d", task.ID, len(rows), final.Attempt)
		}
		assertLayerOneAttemptBounds(t, final, rows)
		rec.assertTaskFidelity(t, final)
	}
	// 第二批：单消费者确定性路径，做第二层精确对账（命中数 == 审计行数 == 尝试计数、
	// 单轮 attempt_no 严格连续、到达时刻不早于排期门禁的 1s 容差）。
	for i, task := range batch2 {
		h.assertDeterministicLedger(t, rec, db, task.ID, []arrivalGate{batch2Gates[i]})
	}

	// 重投消息可能触发执行锁争用的 DeferContendedTask 唤醒点（默认 epTimeout+LockGrace=15s），
	// 放宽静止收敛窗口确保与锁租期不撞窗。
	h.assertQuiesced(t, 25*time.Second)
	assertGroupWatermarksCaughtUp(t, brokers, h.groupID, h.topic, 4)
}

func soleMember(a groupAssignment) string {
	for member := range a.partitions {
		return member
	}
	return ""
}

// TestRebalanceEndpointDisableInFlightAndBatchReplaySkipIntegration：
//  1. 慢请求已通过投递前检查在途执行期间并发禁用 Endpoint，已获锁的当次投递确定性收尾为 SUCCEEDED，
//     禁用后新任务在投递前守卫处直接转入 DEAD_LETTER(ENDPOINT_DISABLED) 且下游零命中；
//  2. 禁用 Endpoint 后执行全局批量死信重放正确跳过该 Endpoint 并汇总 SkippedDisabledEndpoints，
//     重新启用后重放成功收敛 SUCCEEDED，全程做第二层确定性账本对账。
func TestRebalanceEndpointDisableInFlightAndBatchReplaySkipIntegration(t *testing.T) {
	// /slowok 唯一归属 epSlow，路径即语义；通道栅栏替代固定睡眠：
	// 靶场收到请求即通知 inFlight 并挂起，主协程完成建单、入池与并发禁用后才 close(release) 放行。
	inFlight := make(chan struct{})
	var inFlightOnce sync.Once
	release := make(chan struct{})
	rec := newDeliveryRecorder("")
	rec.respond = func(_ recordedDelivery, r *http.Request, w http.ResponseWriter) {
		if r.URL.Path == "/bad400" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/slowok" {
			inFlightOnce.Do(func() { close(inFlight) })
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusOK)
	}
	downstream := httptest.NewServer(rec.Handler())
	t.Cleanup(downstream.Close)

	h := newFlowHarness(t)
	epSlow := h.createEndpoint("rebalance-ep-slow", downstream.URL+"/slowok", "", 5000)
	epOK := h.createEndpoint("rebalance-ep-ok", downstream.URL+"/bad400", "", 5000)
	epDis := h.createEndpoint("rebalance-ep-disabled", downstream.URL+"/bad400", "", 5000)

	h.relayRunner.start()
	h.forwarderRunner.start()
	h.workerRunner.start()

	// 1. 在途投递期间并发禁用：慢任务已通过投递前检查并发出 HTTP，此刻禁用端点。
	slowCode, slowTask := h.createTaskWithDeliverAt(epSlow.ID, "rebalance-disable-inflight", nil)
	if slowCode != http.StatusAccepted {
		t.Fatalf("expected 202 for in-flight task, got %d", slowCode)
	}
	select {
	case <-inFlight:
	case <-time.After(defaultIntegrationWaitTime):
		t.Fatal("timed out waiting for held in-flight delivery to reach downstream")
	}
	// 延迟任务先在端点仍启用时入池排队：禁用发生在其转发之前，
	// 到期后由 Worker 投递前守卫直接转 DEAD_LETTER(ENDPOINT_DISABLED)，下游零命中。
	afterDueAt := h.redisNow().Add(2 * time.Second)
	afterCode, afterTask := h.createTaskWithDeliverAt(epSlow.ID, "rebalance-disabled-queued", &afterDueAt)
	if afterCode != http.StatusAccepted {
		t.Fatalf("expected 202 for queued task, got %d", afterCode)
	}
	waitUntil(t, 5*time.Second, "queued task enters delayed pool", func() bool {
		_, ok := h.delayedScore(afterTask.ID)
		return ok
	})

	// 慢请求仍在途时并发禁用 Endpoint。
	patchCode, patchBody := h.doJSON(http.MethodPatch, "/v1/endpoints/"+epSlow.ID.String(), []byte(`{"enabled":false}`), nil)
	if patchCode != http.StatusOK {
		t.Fatalf("disable endpoint expected 200, got %d: %s", patchCode, patchBody)
	}
	// 禁用已落盘，放行栅栏让在途慢请求确定性收尾为 SUCCEEDED。
	close(release)

	waitTaskStatus(t, h, slowTask.ID, domain.TaskStatusSucceeded)
	if hits := rec.hits(slowTask.ID); hits != 1 {
		t.Fatalf("expected in-flight task exactly 1 downstream hit, got %d", hits)
	}

	afterFinal := waitTaskStatus(t, h, afterTask.ID, domain.TaskStatusDeadLetter)
	if afterFinal.LastError != domain.DeadLetterReasonEndpointDisabled {
		t.Fatalf("expected ENDPOINT_DISABLED dead letter, got %+v", afterFinal)
	}
	if hits := rec.hits(afterTask.ID); hits != 0 {
		t.Fatalf("post-disable task must never reach downstream, got %d hits", hits)
	}

	// 2. 两个端点各压两条 400 死信，随后一个禁用、一个切回 200，执行全局批量重放。
	var okTasks, disTasks []taskResp
	okGates := make([]arrivalGate, 0, 2)
	disGates := make([]arrivalGate, 0, 2)
	for i := range 2 {
		createdBefore := time.Now().UTC()
		code, task := h.createTaskWithDeliverAt(epOK.ID, "rebalance-replay-ok-"+string(rune('a'+i)), nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for ok dead letter %d, got %d", i, code)
		}
		okTasks = append(okTasks, task)
		okGates = append(okGates, arrivalGate{NotBefore: createdBefore, Tolerance: domain.EarlyArrivalClockSkewTolerance})
	}
	for i := range 2 {
		createdBefore := time.Now().UTC()
		code, task := h.createTaskWithDeliverAt(epDis.ID, "rebalance-replay-dis-"+string(rune('a'+i)), nil)
		if code != http.StatusAccepted {
			t.Fatalf("expected 202 for disabled dead letter %d, got %d", i, code)
		}
		disTasks = append(disTasks, task)
		disGates = append(disGates, arrivalGate{NotBefore: createdBefore, Tolerance: domain.EarlyArrivalClockSkewTolerance})
	}
	for _, task := range append(append([]taskResp(nil), okTasks...), disTasks...) {
		waitTaskStatus(t, h, task.ID, domain.TaskStatusDeadLetter)
	}

	patchDisCode, patchDisBody := h.doJSON(http.MethodPatch, "/v1/endpoints/"+epDis.ID.String(), []byte(`{"enabled":false}`), nil)
	if patchDisCode != http.StatusOK {
		t.Fatalf("disable replay endpoint expected 200, got %d: %s", patchDisCode, patchDisBody)
	}
	patchOKCode, patchOKBody := h.doJSON(http.MethodPatch, "/v1/endpoints/"+epOK.ID.String(),
		[]byte(`{"target_url":"`+downstream.URL+`/ok"}`), nil)
	if patchOKCode != http.StatusOK {
		t.Fatalf("retarget ok endpoint expected 200, got %d: %s", patchOKCode, patchOKBody)
	}

	replayBefore := time.Now().UTC()
	replayCode, replayBody := h.doJSON(http.MethodPost, "/v1/dlq/replay", []byte(`{}`), nil)
	if replayCode != http.StatusOK {
		t.Fatalf("global dlq replay expected 200, got %d: %s", replayCode, replayBody)
	}
	var res replayDeadLettersIntegrationResp
	if err := json.Unmarshal(replayBody, &res); err != nil {
		t.Fatalf("decode dlq replay response: %v", err)
	}
	if res.ReplayedCount != 2 || res.Truncated {
		t.Fatalf("expected 2 replayed without truncation, got %+v", res)
	}
	wantIDs := map[uuid.UUID]struct{}{okTasks[0].ID: {}, okTasks[1].ID: {}}
	for _, id := range res.TaskIDs {
		delete(wantIDs, id)
	}
	if len(wantIDs) != 0 {
		t.Fatalf("expected both ok-endpoint dead letters replayed, missing %+v", wantIDs)
	}
	// 跳过汇总：禁用的重放端点 2 条 + 在途禁用端点上的 1 条 ENDPOINT_DISABLED 死信。
	if len(res.SkippedDisabledEndpoints) != 2 {
		t.Fatalf("expected 2 skipped disabled endpoint summaries, got %+v", res.SkippedDisabledEndpoints)
	}
	skippedByEndpoint := map[uuid.UUID]int{}
	for _, skipped := range res.SkippedDisabledEndpoints {
		skippedByEndpoint[skipped.EndpointID] = skipped.SkippedCount
	}
	if skippedByEndpoint[epDis.ID] != 2 || skippedByEndpoint[epSlow.ID] != 1 {
		t.Fatalf("unexpected skipped summary: %+v", skippedByEndpoint)
	}

	db := h.openRawPG(t)
	for i, task := range okTasks {
		final := waitTaskStatus(t, h, task.ID, domain.TaskStatusSucceeded)
		if final.ReplayCount != 1 {
			t.Fatalf("expected replay_count == 1 for task %s, got %+v", task.ID, final)
		}
		gates := []arrivalGate{okGates[i], {NotBefore: replayBefore, Tolerance: domain.EarlyArrivalClockSkewTolerance}}
		h.assertDeterministicLedger(t, rec, db, task.ID, gates)
	}
	for _, task := range disTasks {
		after := h.getTask(task.ID)
		if after.Status != string(domain.TaskStatusDeadLetter) || after.ReplayCount != 0 {
			t.Fatalf("disabled endpoint dead letter %s must stay untouched, got %+v", task.ID, after)
		}
	}

	// 3. 重新启用后重放成功收敛：禁用端点死信全部 SUCCEEDED。
	patchReCode, patchReBody := h.doJSON(http.MethodPatch, "/v1/endpoints/"+epDis.ID.String(),
		[]byte(`{"enabled":true,"target_url":"`+downstream.URL+`/ok"}`), nil)
	if patchReCode != http.StatusOK {
		t.Fatalf("re-enable replay endpoint expected 200, got %d: %s", patchReCode, patchReBody)
	}
	replay2Before := time.Now().UTC()
	replay2Code, replay2Body := h.doJSON(http.MethodPost, "/v1/dlq/replay", []byte(`{}`), nil)
	if replay2Code != http.StatusOK {
		t.Fatalf("second dlq replay expected 200, got %d: %s", replay2Code, replay2Body)
	}
	var res2 replayDeadLettersIntegrationResp
	if err := json.Unmarshal(replay2Body, &res2); err != nil {
		t.Fatalf("decode second dlq replay response: %v", err)
	}
	if res2.ReplayedCount != 2 {
		t.Fatalf("expected 2 replayed on re-enabled endpoint, got %+v", res2)
	}
	for i, task := range disTasks {
		final := waitTaskStatus(t, h, task.ID, domain.TaskStatusSucceeded)
		if final.ReplayCount != 1 {
			t.Fatalf("expected replay_count == 1 for task %s, got %+v", task.ID, final)
		}
		gates := []arrivalGate{disGates[i], {NotBefore: replay2Before, Tolerance: domain.EarlyArrivalClockSkewTolerance}}
		h.assertDeterministicLedger(t, rec, db, task.ID, gates)
	}

	afterSnap := h.snapshotTask(afterTask.ID)
	slowSnap := h.snapshotTask(slowTask.ID)
	h.assertQuiesced(t, 15*time.Second)
	assertTaskFrozen(t, "endpoint-disabled dead letter after quiesce", afterSnap, h.snapshotTask(afterTask.ID))
	assertTaskFrozen(t, "in-flight succeeded task after quiesce", slowSnap, h.snapshotTask(slowTask.ID))
}

// waitTaskStatus 轮询等待任务到达指定状态并返回终态快照。
func waitTaskStatus(t *testing.T, h *flowHarness, id uuid.UUID, status domain.TaskStatus) domain.Task {
	t.Helper()
	waitUntil(t, defaultIntegrationWaitTime, "task "+id.String()+" to reach "+string(status), func() bool {
		return h.getTask(id).Status == string(status)
	})
	return h.snapshotTask(id)
}
