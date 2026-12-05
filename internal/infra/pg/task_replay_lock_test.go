package pg_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

// hasBlockedRowLock 检查隔离库中是否存在等待行级/事务锁的未授予请求
// （行锁等待在 pg_locks 中表现为 tuple 或 transactionid 的未授予锁请求）。
func hasBlockedRowLock(db *sql.DB) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var count int
	// 按 datname 过滤：并行执行的其它包测试共享同一 PG 实例，不得把它们库内的锁等待误判为本库阻塞。
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM pg_locks l
		JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE NOT l.granted AND l.locktype IN ('tuple', 'transactionid')
		  AND a.datname = current_database() AND a.pid <> pg_backend_pid()
	`).Scan(&count); err != nil {
		return false
	}
	return count > 0
}

func waitForCond(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestStore_ReplayEndpointShareLockSerialization(t *testing.T) {
	env := setupIsolatedPG(t)
	raw := openReplayRawConn(t, env)
	ctx := context.Background()
	replayAt := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)

	t.Run("replay_for_share_blocks_concurrent_endpoint_disable", func(t *testing.T) {
		// 两个端点：epLow.ID < epHigh.ID，使批量重放的 FOR SHARE 按 id ASC 先锁 epLow 再在 epHigh 上阻塞。
		epA := mustCreateTestEndpoint(t, env.store, "share-low")
		epB := mustCreateTestEndpoint(t, env.store, "share-high")
		if epA.ID.String() > epB.ID.String() {
			epA, epB = epB, epA
		}
		t0 := replayAt.Add(-3 * time.Minute)
		dlLow := insertTaskRow(t, raw, epA.ID, "dl-share-low", "DEAD_LETTER", t0, t0, &t0)
		dlHigh := insertTaskRow(t, raw, epB.ID, "dl-share-high", "DEAD_LETTER", t0, t0, &t0)

		// 外部事务先占住 epHigh 行（FOR UPDATE 未提交）：重放的 FOR SHARE 复查在已锁住 epLow 后阻塞于此。
		blockTx, err := raw.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin external blocking tx: %v", err)
		}
		t.Cleanup(func() { _ = blockTx.Rollback() })
		if _, err := blockTx.ExecContext(ctx,
			"SELECT id FROM endpoints WHERE id = $1 FOR UPDATE", epB.ID,
		); err != nil {
			t.Fatalf("hold endpoint row lock failed: %v", err)
		}

		type replayOutcome struct {
			res domain.DeadLetterReplayResult
			err error
		}
		replayCh := make(chan replayOutcome, 1)
		go func() {
			res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
			replayCh <- replayOutcome{res: res, err: err}
		}()

		// 等到重放真实阻塞在 epHigh 行锁上（此刻 epLow 的 FOR SHARE 已在手）再发起并发禁用。
		// 期间若重放提前返回（错误或空结果），直接暴露其结果便于诊断。
		waitForCond(t, 5*time.Second, "replay blocked on endpoint row lock", func() bool {
			select {
			case out := <-replayCh:
				t.Fatalf("replay finished before endpoint lock wait: res=%+v err=%v", out.res, out.err)
				return false
			default:
			}
			return hasBlockedRowLock(raw)
		})

		disabledEp, err := env.store.GetEndpoint(ctx, epA.ID)
		if err != nil {
			t.Fatalf("GetEndpoint(epLow) failed: %v", err)
		}
		expected := disabledEp.UpdatedAt
		if err := disabledEp.ApplyUpdate(domain.UpdateEndpointParams{Enabled: ptrBool(false)}, replayAt); err != nil {
			t.Fatalf("ApplyUpdate(disable) failed: %v", err)
		}
		disableDone := make(chan error, 1)
		go func() {
			disableDone <- env.store.UpdateEndpoint(ctx, disabledEp, expected)
		}()

		// 重放持 FOR SHARE 期间并发禁用被阻塞串行化，不得提前完成。
		select {
		case err := <-disableDone:
			t.Fatalf("UpdateEndpoint must block while replay holds FOR SHARE, got err=%v", err)
		case <-time.After(300 * time.Millisecond):
		}

		// 放行外部锁：重放完整提交后禁用才继续，且重放结果包含两条死信。
		if err := blockTx.Rollback(); err != nil {
			t.Fatalf("rollback external blocking tx: %v", err)
		}

		select {
		case out := <-replayCh:
			if out.err != nil {
				t.Fatalf("ReplayDeadLetters failed after block release: %v", out.err)
			}
			if !equalIDs(out.res.TaskIDs, []uuid.UUID{dlLow, dlHigh}) {
				t.Fatalf("expected both dead letters replayed, got %v", out.res.TaskIDs)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for replay after block release")
		}

		select {
		case err := <-disableDone:
			if err != nil {
				t.Fatalf("expected serialized disable to succeed after replay commit, got %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for serialized endpoint disable")
		}
	})

	t.Run("uncommitted_disable_makes_replay_task_wait_then_fail_disabled", func(t *testing.T) {
		ep := mustCreateTestEndpoint(t, env.store, "share-disable-first")
		t0 := replayAt.Add(-2 * time.Minute)
		dl := insertTaskRow(t, raw, ep.ID, "dl-disable-first", "DEAD_LETTER", t0, t0, &t0)

		// 禁用先持锁未提交：单条重放在 endpoints FOR SHARE 上等待，
		// 提交后重放按最新版本感知禁用并返回 ErrEndpointDisabled。
		disableTx, err := raw.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin uncommitted disable tx: %v", err)
		}
		t.Cleanup(func() { _ = disableTx.Rollback() })
		if _, err := disableTx.ExecContext(ctx,
			"UPDATE endpoints SET enabled = FALSE WHERE id = $1", ep.ID,
		); err != nil {
			t.Fatalf("hold uncommitted disable failed: %v", err)
		}

		type replayOutcome struct {
			task domain.Task
			err  error
		}
		replayCh := make(chan replayOutcome, 1)
		go func() {
			task, err := env.store.ReplayTask(ctx, dl, 2*time.Hour, replayAt)
			replayCh <- replayOutcome{task: task, err: err}
		}()

		select {
		case out := <-replayCh:
			t.Fatalf("ReplayTask must wait on uncommitted disable, got task=%+v err=%v", out.task, out.err)
		case <-time.After(300 * time.Millisecond):
		}

		if err := disableTx.Commit(); err != nil {
			t.Fatalf("commit uncommitted disable failed: %v", err)
		}

		select {
		case out := <-replayCh:
			if !errors.Is(out.err, domain.ErrEndpointDisabled) {
				t.Fatalf("expected ErrEndpointDisabled after disable commit, got %v", out.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for replay after disable commit")
		}

		// 死信保持 DEAD_LETTER 不被重放。
		got, err := env.store.GetTask(ctx, dl)
		if err != nil || got.Status != domain.TaskStatusDeadLetter || got.ReplayCount != 0 {
			t.Fatalf("expected dead letter untouched, got %+v err=%v", got, err)
		}
	})

	t.Run("full_batch_filtered_by_concurrent_disable_still_reports_truncated_for_later_endpoint", func(t *testing.T) {
		epDisabled := mustCreateTestEndpoint(t, env.store, "share-batch-ep1")
		epRemaining := mustCreateTestEndpoint(t, env.store, "share-batch-ep2")
		tEarly := replayAt.Add(-10 * time.Minute)
		tLate := replayAt.Add(-5 * time.Minute)

		for i := range domain.MaxDeadLetterReplayBatch {
			insertTaskRow(t, raw, epDisabled.ID, "dl-batch-ep1-"+uuid.NewString()[:8]+"-"+string(rune('a'+i%26)), "DEAD_LETTER", tEarly, tEarly, &tEarly)
		}
		laterDL := insertTaskRow(t, raw, epRemaining.ID, "dl-batch-ep2-tail", "DEAD_LETTER", tLate, tLate, &tLate)

		// 禁用事务先修改 epDisabled 但未提交：
		// ReplayDeadLetters 第 1 步 FOR UPDATE OF tasks 仅锁 tasks，按 MVCC 快照仍锁满 epDisabled 的 500 行，
		// 随后在第 2 步 endpoints FOR SHARE 复查上等待 disableTx 提交。
		disableTx, err := raw.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin uncommitted disable tx: %v", err)
		}
		t.Cleanup(func() { _ = disableTx.Rollback() })
		if _, err := disableTx.ExecContext(ctx,
			"UPDATE endpoints SET enabled = FALSE WHERE id = $1", epDisabled.ID,
		); err != nil {
			t.Fatalf("hold uncommitted disable failed: %v", err)
		}

		type replayOutcome struct {
			res domain.DeadLetterReplayResult
			err error
		}
		replayCh := make(chan replayOutcome, 1)
		go func() {
			res, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
			replayCh <- replayOutcome{res: res, err: err}
		}()

		waitForCond(t, 5*time.Second, "batch replay blocked on epDisabled FOR SHARE", func() bool {
			select {
			case out := <-replayCh:
				t.Fatalf("batch replay finished before FOR SHARE wait: res=%+v err=%v", out.res, out.err)
				return false
			default:
			}
			return hasBlockedRowLock(raw)
		})

		if err := disableTx.Commit(); err != nil {
			t.Fatalf("commit disable tx failed: %v", err)
		}

		select {
		case out := <-replayCh:
			if out.err != nil {
				t.Fatalf("ReplayDeadLetters failed: %v", out.err)
			}
			if len(out.res.TaskIDs) != 0 {
				t.Fatalf("expected 0 replayed tasks from disabled endpoint batch, got %d", len(out.res.TaskIDs))
			}
			if !out.res.Truncated {
				t.Fatal("expected Truncated=true so caller continues draining later enabled endpoint dead letters")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for batch replay after disable commit")
		}

		// 紧随其后的下一轮批量重放即可正常捞出排在后面的 epRemaining 死信。
		nextRes, err := env.store.ReplayDeadLetters(ctx, domain.DeadLetterReplayFilter{}, 2*time.Hour, replayAt)
		if err != nil {
			t.Fatalf("second ReplayDeadLetters failed: %v", err)
		}
		if !equalIDs(nextRes.TaskIDs, []uuid.UUID{laterDL}) || nextRes.Truncated {
			t.Fatalf("expected second batch to replay laterDL=%s with Truncated=false, got %+v", laterDL, nextRes)
		}
	})
}

func ptrBool(v bool) *bool {
	return &v
}
