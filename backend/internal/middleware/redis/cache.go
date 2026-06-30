package redis

import (
	"context"
	"errors"
	"time"
)

// GetBytes 获取缓存值（字节数组形式）
//
// 从 Redis 中获取指定键的值，以字节数组形式返回。
// 如果键不存在，返回 redis.Nil 错误，可通过 IsMiss() 判断。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 缓存键名
//
// 返回值：
//   - []byte: 缓存值的字节数组
//   - error: 获取失败时的错误信息
func (c *Client) GetBytes(ctx context.Context, key string) ([]byte, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil, errors.New("redis client not initialized")
	}
	// 获取键值并以字节数组形式返回
	return c.rdb.Get(ctx, key).Bytes()
}

// SetBytes 设置缓存值（字节数组形式）
//
// 将字节数组形式的值存储到 Redis 中，并设置过期时间。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 缓存键名
//   - value: 缓存值的字节数组
//   - ttl: 过期时间，0 表示永不过期
//
// 返回值：
//   - error: 设置失败时的错误信息
func (c *Client) SetBytes(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return errors.New("redis client not initialized")
	}
	// 设置键值和过期时间
	return c.rdb.Set(ctx, key, value, ttl).Err()
}

// Del 删除指定的缓存键
//
// 从 Redis 中删除指定的键。如果键不存在，不会报错。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 要删除的缓存键名
//
// 返回值：
//   - error: 删除失败时的错误信息
func (c *Client) Del(ctx context.Context, key string) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return errors.New("redis client not initialized")
	}
	// 删除键
	return c.rdb.Del(ctx, key).Err()
}

// DelByPattern 按模式批量删除缓存键
//
// 使用 SCAN 命令遍历匹配指定模式的所有键，并逐一删除。
// 相对于 KEYS 命令，SCAN 方式更安全，不会阻塞 Redis。
// 注意：删除操作是逐个进行的，不是原子的。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - pattern: 键名匹配模式，支持通配符（如 "user:*"）
//
// 返回值：
//   - error: 遍历或删除失败时的错误信息
func (c *Client) DelByPattern(ctx context.Context, pattern string) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 使用 SCAN 迭代器遍历匹配的键
	iter := c.rdb.Scan(ctx, 0, pattern, 0).Iterator()
	for iter.Next(ctx) {
		// 逐个删除键，忽略单个删除失败
		_ = c.rdb.Del(ctx, iter.Val())
	}
	// 返回迭代器的错误
	return iter.Err()
}

// MGet 批量获取多个缓存键的值
//
// 一次性获取多个键的值，返回值顺序与输入键的顺序一致。
// 如果某个键不存在，对应位置的值为 nil。
//
// 参数：
//   - cacheCtx: 上下文，用于控制请求生命周期
//   - cacheKeys: 要获取的缓存键名列表
//
// 返回值：
//   - []interface{}: 缓存值列表，顺序与输入键一致，不存在的键值为 nil
//   - error: 获取失败时的错误信息
func (c *Client) MGet(cacheCtx context.Context, cacheKeys ...string) ([]interface{}, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil, errors.New("redis client not initialized")
	}
	// 批量获取键值
	return c.rdb.MGet(cacheCtx, cacheKeys...).Result()
}
