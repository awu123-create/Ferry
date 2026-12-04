package redis

import goredis "github.com/redis/go-redis/v9"

// RawClient 向 package redis_test 暴露底层 go-redis 客户端，
// 供真实 Redis 单测直连操纵延迟池、租约与取消标记键（见 docs/standards/go/code.md 测试切口约定）。
func RawClient(c *Client) *goredis.Client {
	return c.rdb
}
