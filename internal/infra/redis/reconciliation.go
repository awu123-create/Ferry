package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/awu123-create/ferry/internal/domain"
)

// restoreDelayedScript 把已确认遗失的在途任务按 Redis 自己的当前时间补回 ferry:delayed。
// 对每条候选任务（member 在 ARGV、对应 executionLockKey 与 cancelledDelayedKey 在 KEYS 中）：
//  1. 已有取消标记：清掉延迟池与租约表里的残留并跳过，防止对账把已取消任务复活；
//  2. 仍有活跃 Execution Lock：说明任务正在别的节点手上，跳过；
//  3. ZADD NX now_ms：仅当任务确实不在池中时才补回（不覆盖别人已写好的正式排期），
//     且只有实际新增（added == 1）时才顺手清掉可能残留的孤儿租约记录，绝不误删有效租约。
//
// 见 docs/adr/0003-redis-zset-lease-and-pg-reconciler.md 与
// docs/adr/0008-concurrency-fencing-and-flow-control-hardening.md。
var restoreDelayedScript = goredis.NewScript(`
	local t = redis.call("TIME")
	local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
	local now_str = string.format("%.0f", now_ms)
	local restored = 0
	for i = 1, #ARGV do
		local member = ARGV[i]
		local lock_key = KEYS[2 * i + 1]
		local cancel_key = KEYS[2 * i + 2]
		if redis.call("EXISTS", cancel_key) == 1 then
			redis.call("ZREM", KEYS[1], member)
			redis.call("HDEL", KEYS[2], member)
		elseif redis.call("EXISTS", lock_key) == 0 then
			local added = redis.call("ZADD", KEYS[1], "NX", now_str, member)
			if added == 1 then
				redis.call("HDEL", KEYS[2], member)
				restored = restored + 1
			end
		end
	end
	return restored
`)

// InspectDelayedTasks 批量探活一组任务在延迟池、执行互斥锁与调度租约簿中的当前状态。
func (c *Client) InspectDelayedTasks(ctx context.Context, taskIDs []uuid.UUID) ([]domain.DelayedTaskState, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}

	// 普通管道逐命令收发：ZScore / HGet 对缺失成员返回 goredis.Nil，会让 pipe.Exec 聚合报错，
	// 必须随后逐命令检查并只忽略 Nil。
	pipe := c.rdb.Pipeline()
	scoreCmds := make([]*goredis.FloatCmd, len(taskIDs))
	lockCmds := make([]*goredis.IntCmd, len(taskIDs))
	leaseCmds := make([]*goredis.StringCmd, len(taskIDs))
	for i, id := range taskIDs {
		if id == uuid.Nil {
			return nil, fmt.Errorf("inspect delayed tasks: task id must not be empty")
		}
		idStr := id.String()
		scoreCmds[i] = pipe.ZScore(ctx, delayedQueueKey, idStr)
		lockCmds[i] = pipe.Exists(ctx, executionLockKey(id))
		leaseCmds[i] = pipe.HGet(ctx, delayedLeaseKey, idStr)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("inspect delayed tasks: %w", err)
	}

	states := make([]domain.DelayedTaskState, len(taskIDs))
	for i, id := range taskIDs {
		state := domain.DelayedTaskState{TaskID: id}

		if score, err := scoreCmds[i].Result(); err == nil {
			state.InDelayedPool = true
			// ZSet 分数由整数毫秒字符串写入，Round 只消除浮点往返尾差。
			state.ScoreUnixMilli = int64(math.Round(score))
		} else if !errors.Is(err, goredis.Nil) {
			return nil, fmt.Errorf("inspect delayed tasks: %w", err)
		}

		if locked, err := lockCmds[i].Result(); err != nil {
			return nil, fmt.Errorf("inspect delayed tasks: %w", err)
		} else if locked > 0 {
			state.ExecutionLocked = true
		}

		leaseVal, leaseErr := leaseCmds[i].Result()
		if leaseErr != nil && !errors.Is(leaseErr, goredis.Nil) {
			return nil, fmt.Errorf("inspect delayed tasks: %w", leaseErr)
		}
		// 池中分数与租约登记同毫秒，说明这是 Forwarder 转发途中续的临时租约而非正式排期。
		if leaseErr == nil && state.InDelayedPool {
			if leaseMs, convErr := strconv.ParseInt(leaseVal, 10, 64); convErr == nil && leaseMs == state.ScoreUnixMilli {
				state.ScheduleLeaseActive = true
			}
		}

		states[i] = state
	}
	return states, nil
}

// RestoreDelayedBatch 用单条原子脚本把遗失的在途任务补回 ferry:delayed，返回实际补回条数。
func (c *Client) RestoreDelayedBatch(ctx context.Context, taskIDs []uuid.UUID) (int, error) {
	if len(taskIDs) == 0 {
		return 0, nil
	}

	keys := make([]string, 0, 2*len(taskIDs)+2)
	keys = append(keys, delayedQueueKey, delayedLeaseKey)
	args := make([]any, 0, len(taskIDs))
	for _, id := range taskIDs {
		if id == uuid.Nil {
			return 0, fmt.Errorf("restore delayed tasks: task id must not be empty")
		}
		keys = append(keys, executionLockKey(id), cancelledDelayedKey(id))
		args = append(args, id.String())
	}

	restored, err := restoreDelayedScript.Run(ctx, c.rdb, keys, args...).Int()
	if err != nil {
		return 0, fmt.Errorf("restore delayed tasks: %w", err)
	}
	return restored, nil
}
