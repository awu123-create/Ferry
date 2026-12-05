package redis

import (
	"context"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/awu123-create/ferry/internal/domain"
)

// restoreDelayedScript 把对账判定需要修复的候选任务按 Redis 自己的当前时间收敛回 ferry:delayed。
// 每条候选任务（member 与 deadline_ms = ceil(cand.DeadlineAt) 成对在 ARGV，
// 对应 executionLockKey 与 cancelledDelayedKey 在 KEYS 中）：
//  1. 已有取消标记：清掉延迟池与租约表里的残留并跳过，防止对账把已取消任务复活；
//  2. 仍有活跃 Execution Lock：说明任务正在别的节点手上，跳过；
//  3. 不在延迟池：ZADD NX now_ms 补回（不覆盖别人已写好的正式排期），实际新增时顺手清掉孤儿租约；
//  4. 已在延迟池：仅当无活跃转发租约、池中排期不早于 DeadlineAt 且确实晚于修复目标时，
//     把分数收敛到 max(redis_now_ms, deadline_ms)：
//     - Deadline 已过 -> 拉回 redis_now_ms 立即唤醒，交 Worker 转入 DEAD_LETTER (TTL_EXPIRED)；
//     - Deadline 未到但池中排期越过了它 -> 收拢到 ceil_ms(DeadlineAt)，绝不提前拉到 now 误发 HTTP。
//
// 见 docs/adr/0003-redis-zset-lease-and-pg-reconciler.md 与
// docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md。
var restoreDelayedScript = goredis.NewScript(`
	local t = redis.call("TIME")
	local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
	local now_str = string.format("%.0f", now_ms)
	local repaired = 0
	for i = 1, #ARGV / 2 do
		local member = ARGV[2 * i - 1]
		local deadline_ms = tonumber(ARGV[2 * i])
		local lock_key = KEYS[2 * i + 1]
		local cancel_key = KEYS[2 * i + 2]
		if redis.call("EXISTS", cancel_key) == 1 then
			redis.call("ZREM", KEYS[1], member)
			redis.call("HDEL", KEYS[2], member)
		elseif redis.call("EXISTS", lock_key) == 0 then
			local cur_score = redis.call("ZSCORE", KEYS[1], member)
			if not cur_score then
				local added = redis.call("ZADD", KEYS[1], "NX", now_str, member)
				if added == 1 then
					redis.call("HDEL", KEYS[2], member)
					repaired = repaired + 1
				end
			else
				local leased = redis.call("HGET", KEYS[2], member)
				local repair_ms = math.max(now_ms, deadline_ms)
				if not (leased and tonumber(leased) == tonumber(cur_score))
					and tonumber(cur_score) >= deadline_ms
					and tonumber(cur_score) > repair_ms then
					redis.call("ZADD", KEYS[1], "XX", string.format("%.0f", repair_ms), member)
					redis.call("HDEL", KEYS[2], member)
					repaired = repaired + 1
				end
			end
		end
	end
	return repaired
`)

// inspectDelayedScript 在单次原子调用内读取每条任务的 ZSCORE / EXISTS / HGET，
// 消除分三次读取的非原子 Pipeline 在并发 ClaimDelayed / AckDelayed 插队时产生的租约误判撕裂。
// 每条任务固定返回 3 个字段：池中分数（空串表示不在池中）、执行锁存在位（0/1）与租约登记（空串表示无租约）。
var inspectDelayedScript = goredis.NewScript(`
	local out = {}
	for i = 1, #ARGV do
		local member = ARGV[i]
		local score = redis.call("ZSCORE", KEYS[1], member)
		local lock = redis.call("EXISTS", KEYS[2 + i])
		local lease = redis.call("HGET", KEYS[2], member)
		out[3 * i - 2] = score or ""
		out[3 * i - 1] = lock
		out[3 * i] = lease or ""
	end
	return out
`)

// InspectDelayedTasks 批量探活一组任务在延迟池、执行互斥锁与调度租约簿中的当前状态。
func (c *Client) InspectDelayedTasks(ctx context.Context, taskIDs []uuid.UUID) ([]domain.DelayedTaskState, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}

	keys := make([]string, 0, len(taskIDs)+2)
	keys = append(keys, delayedQueueKey, delayedLeaseKey)
	args := make([]any, 0, len(taskIDs))
	for _, id := range taskIDs {
		if id == uuid.Nil {
			return nil, fmt.Errorf("inspect delayed tasks: task id must not be empty")
		}
		keys = append(keys, executionLockKey(id))
		args = append(args, id.String())
	}

	res, err := inspectDelayedScript.Run(ctx, c.rdb, keys, args...).Slice()
	if err != nil {
		return nil, fmt.Errorf("inspect delayed tasks: %w", err)
	}
	if len(res) != 3*len(taskIDs) {
		return nil, fmt.Errorf("inspect delayed tasks: got %d fields for %d tasks", len(res), len(taskIDs))
	}

	states := make([]domain.DelayedTaskState, len(taskIDs))
	for i, id := range taskIDs {
		state := domain.DelayedTaskState{TaskID: id}

		// ZSet 分数由整数毫秒字符串写入，直接按整数解析；缺失成员返回空串。
		if score, ok := res[3*i].(string); ok && score != "" {
			scoreMs, convErr := strconv.ParseInt(score, 10, 64)
			if convErr != nil {
				return nil, fmt.Errorf("inspect delayed tasks: invalid zset score %q for task %s: %w", score, id, convErr)
			}
			state.InDelayedPool = true
			state.ScoreUnixMilli = scoreMs
		}

		if locked, ok := res[3*i+1].(int64); ok && locked > 0 {
			state.ExecutionLocked = true
		}

		// 池中分数与租约登记同毫秒，说明这是 Forwarder 转发途中续的临时租约而非正式排期。
		if lease, ok := res[3*i+2].(string); ok && lease != "" && state.InDelayedPool {
			if leaseMs, convErr := strconv.ParseInt(lease, 10, 64); convErr == nil && leaseMs == state.ScoreUnixMilli {
				state.ScheduleLeaseActive = true
			}
		}

		states[i] = state
	}
	return states, nil
}

// RestoreDelayedBatch 用单条原子脚本把对账判定需要修复的候选任务收敛回 ferry:delayed，返回实际修复条数。
func (c *Client) RestoreDelayedBatch(ctx context.Context, candidates []domain.ReconcileCandidate) (int, error) {
	if len(candidates) == 0 {
		return 0, nil
	}

	keys := make([]string, 0, 2*len(candidates)+2)
	keys = append(keys, delayedQueueKey, delayedLeaseKey)
	args := make([]any, 0, 2*len(candidates))
	for i, cand := range candidates {
		if cand.ID == uuid.Nil {
			return 0, fmt.Errorf("restore delayed tasks: candidate %d has empty task id", i)
		}
		keys = append(keys, executionLockKey(cand.ID), cancelledDelayedKey(cand.ID))
		args = append(args, cand.ID.String(), strconv.FormatInt(domain.CeilUnixMilli(cand.DeadlineAt), 10))
	}

	restored, err := restoreDelayedScript.Run(ctx, c.rdb, keys, args...).Int()
	if err != nil {
		return 0, fmt.Errorf("restore delayed tasks: %w", err)
	}
	return restored, nil
}
