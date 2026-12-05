package redis_test

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/awu123-create/ferry/internal/infra/redis"
)

const (
	defaultTestRedisAddr   = "localhost:6379"
	defaultTestRedisUnitDB = 14
)

func openTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping real Redis test in -short mode")
	}

	addr := strings.TrimSpace(os.Getenv("FERRY_TEST_REDIS_ADDR"))
	if addr == "" {
		addr = defaultTestRedisAddr
	}
	password := os.Getenv("FERRY_TEST_REDIS_PASSWORD")
	db := defaultTestRedisUnitDB
	if rawDB := strings.TrimSpace(os.Getenv("FERRY_TEST_REDIS_UNIT_DB")); rawDB != "" {
		parsed, err := strconv.Atoi(rawDB)
		if err != nil {
			t.Fatalf("invalid FERRY_TEST_REDIS_UNIT_DB %q: %v", rawDB, err)
		}
		db = parsed
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := redis.New(ctx, addr, password, db)
	if err != nil {
		t.Fatalf("connect test redis %s db=%d (run `make up` first): %v", addr, db, err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})
	// 注册晚于 Close（LIFO 先执行）：收尾断言临时键全部带有限 TTL 后才关连接。
	t.Cleanup(func() {
		assertNoPermanentResidueKeys(t, client)
	})
	return client
}

// assertNoPermanentResidueKeys 扫描当前测试 DB 的全部残留键：除常驻 ferry:delayed (ZSET) 与
// ferry:delayed:lease (HASH) 外，任何临时协调/防重键（执行锁、取消标记等）在 noeviction 实例上
// 必须带有限 TTL（PTTL > 0），严禁出现 PTTL == -1 的永不过期死键。
// 在 t.Cleanup 中注册于 client.Close 之前（LIFO 先执行），或在收尾 FlushDB 前直接调用。
func assertNoPermanentResidueKeys(t *testing.T, client *redis.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rdb := redis.RawClient(client)
	keys, err := rdb.Keys(ctx, "*").Result()
	if err != nil {
		t.Fatalf("scan residue keys failed: %v", err)
	}
	for _, key := range keys {
		if key == "ferry:delayed" || key == "ferry:delayed:lease" {
			continue
		}
		pttl, pttlErr := rdb.PTTL(ctx, key).Result()
		if pttlErr != nil {
			t.Fatalf("PTTL %s failed: %v", key, pttlErr)
		}
		if pttl == -2 {
			// 扫描与探测之间该键已自然过期消失，不是死键。
			continue
		}
		if pttl <= 0 {
			t.Fatalf("residue key %s has no bounded TTL (PTTL=%v); permanent keys are forbidden on the noeviction instance", key, pttl)
		}
	}
}

func TestExecutionLock_AcquireMutexExtendAndOwnerRelease(t *testing.T) {
	client := openTestRedis(t)
	ctx := context.Background()
	taskID := uuid.New()

	token1, acquired, err := client.AcquireExecutionLock(ctx, taskID, 2*time.Second)
	if err != nil || !acquired || token1 == "" {
		t.Fatalf("expected first acquire to succeed, token=%q acquired=%v err=%v", token1, acquired, err)
	}
	t.Cleanup(func() {
		_ = client.ReleaseExecutionLock(context.Background(), taskID, token1)
	})

	// 锁被持有期间，第二方抢锁必须返回 acquired=false。
	if token2, ok, err := client.AcquireExecutionLock(ctx, taskID, 2*time.Second); err != nil || ok || token2 != "" {
		t.Fatalf("expected mutex rejection while locked, token=%q acquired=%v err=%v", token2, ok, err)
	}

	// 错误 token 无法续期，正确 token 续期成功。
	if extended, err := client.ExtendExecutionLock(ctx, taskID, "wrong-token", 5*time.Second); err != nil || extended {
		t.Fatalf("expected wrong-token extend=false, got extended=%v err=%v", extended, err)
	}
	if extended, err := client.ExtendExecutionLock(ctx, taskID, token1, 5*time.Second); err != nil || !extended {
		t.Fatalf("expected owner extend=true, got extended=%v err=%v", extended, err)
	}

	// 错误 token 释放不得误删持有人锁。
	if err := client.ReleaseExecutionLock(ctx, taskID, "wrong-token"); err != nil {
		t.Fatalf("ReleaseExecutionLock with wrong token returned error: %v", err)
	}
	if _, ok, err := client.AcquireExecutionLock(ctx, taskID, 2*time.Second); err != nil || ok {
		t.Fatalf("lock was erroneously deleted by non-owner; acquired=%v err=%v", ok, err)
	}

	// 持有人正确释放后，新调用方可立刻抢到锁。
	if err := client.ReleaseExecutionLock(ctx, taskID, token1); err != nil {
		t.Fatalf("owner ReleaseExecutionLock failed: %v", err)
	}
	token3, ok, err := client.AcquireExecutionLock(ctx, taskID, 2*time.Second)
	if err != nil || !ok || token3 == "" {
		t.Fatalf("expected acquire after release to succeed, token=%q acquired=%v err=%v", token3, ok, err)
	}
	_ = client.ReleaseExecutionLock(ctx, taskID, token3)
}

func TestExecutionLock_ExpiryAllowsTakeoverAndRejectsStaleOwner(t *testing.T) {
	client := openTestRedis(t)
	ctx := context.Background()
	taskID := uuid.New()

	token1, acquired, err := client.AcquireExecutionLock(ctx, taskID, 150*time.Millisecond)
	if err != nil || !acquired {
		t.Fatalf("first acquire failed: acquired=%v err=%v", acquired, err)
	}

	time.Sleep(250 * time.Millisecond)

	// 锁自然过期后，旧持有人续期必须失败。
	if extended, err := client.ExtendExecutionLock(ctx, taskID, token1, 2*time.Second); err != nil || extended {
		t.Fatalf("expected expired lock extend=false, got extended=%v err=%v", extended, err)
	}

	// 新持有人接管后，旧持有人调用释放不得误删新持有人锁。
	token2, acquired, err := client.AcquireExecutionLock(ctx, taskID, 3*time.Second)
	if err != nil || !acquired {
		t.Fatalf("takeover acquire failed: acquired=%v err=%v", acquired, err)
	}
	t.Cleanup(func() {
		_ = client.ReleaseExecutionLock(context.Background(), taskID, token2)
	})

	if err := client.ReleaseExecutionLock(ctx, taskID, token1); err != nil {
		t.Fatalf("stale release returned error: %v", err)
	}
	if _, ok, err := client.AcquireExecutionLock(ctx, taskID, time.Second); err != nil || ok {
		t.Fatalf("stale token deleted takeover owner lock; acquired=%v err=%v", ok, err)
	}
}

type setCommandCaptureHook struct {
	lastPX int64
	found  bool
}

func (h *setCommandCaptureHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return next
}

func (h *setCommandCaptureHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		args := cmd.Args()
		if len(args) >= 5 && strings.EqualFold(cmd.Name(), "set") {
			for i := 0; i < len(args)-1; i++ {
				if opt, ok := args[i].(string); ok && strings.EqualFold(opt, "px") {
					if px, ok := args[i+1].(int64); ok {
						h.lastPX = px
						h.found = true
					}
				}
			}
		}
		return next(ctx, cmd)
	}
}

func (h *setCommandCaptureHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func TestExecutionLock_AcquireCeilsSubAndFractionalMillisecondTTL(t *testing.T) {
	client := openTestRedis(t)
	hook := &setCommandCaptureHook{}
	redis.RawClient(client).AddHook(hook)
	ctx := context.Background()

	cases := []struct {
		name   string
		ttl    time.Duration
		wantPX int64
	}{
		{name: "sub_millisecond_500us_ceils_to_1ms", ttl: 500 * time.Microsecond, wantPX: 1},
		{name: "fractional_1500us_ceils_to_2ms", ttl: 1500 * time.Microsecond, wantPX: 2},
		{name: "fractional_2000_5ms_ceils_to_2001ms", ttl: 2*time.Second + 500*time.Microsecond, wantPX: 2001},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hook.lastPX = 0
			hook.found = false

			taskID := uuid.New()
			token, acquired, err := client.AcquireExecutionLock(ctx, taskID, tc.ttl)
			if err != nil || !acquired || token == "" {
				t.Fatalf("AcquireExecutionLock(%v) failed: token=%q acquired=%v err=%v", tc.ttl, token, acquired, err)
			}
			t.Cleanup(func() {
				_ = client.ReleaseExecutionLock(context.Background(), taskID, token)
			})
			if !hook.found || hook.lastPX != tc.wantPX {
				t.Fatalf("expected Redis SET PX %d for ttl=%v, got found=%v px=%d", tc.wantPX, tc.ttl, hook.found, hook.lastPX)
			}
		})
	}
}
