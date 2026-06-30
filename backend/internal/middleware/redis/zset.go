package redis

import (
	"context"
	"errors"
	"time"

	redis "github.com/redis/go-redis/v9"
)

// ZincrBy 对 ZSet 中指定成员的分数进行增量更新
//
// 增加或减少有序集合中成员的分数值。如果成员不存在，则创建并设置分数为增量值。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - member: 成员名称
//   - score: 分数增量，正数增加，负数减少
//
// 返回值：
//   - error: 操作失败时的错误信息
func (c *Client) ZincrBy(ctx context.Context, key string, member string, score float64) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 增加成员的分数
	return c.rdb.ZIncrBy(ctx, key, score, member).Err()
}

// ZAdd 向 ZSet 中添加一个或多个成员
//
// 将一个或多个成员及其分数添加到有序集合中。
// 如果成员已存在，则更新其分数。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - members: 要添加的成员列表，每个成员包含分数和值
//
// 返回值：
//   - error: 操作失败时的错误信息
func (c *Client) ZAdd(ctx context.Context, key string, members ...redis.Z) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 添加成员到有序集合
	return c.rdb.ZAdd(ctx, key, members...).Err()
}

// ZRemRangeByRank 按排名范围删除 ZSet 中的成员
//
// 删除有序集合中指定排名范围内的所有成员。
// 排名从 0 开始，0 表示分数最低的成员。
// 支持负数，-1 表示分数最高的成员。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - start: 起始排名（包含）
//   - stop: 结束排名（包含）
//
// 返回值：
//   - error: 操作失败时的错误信息
func (c *Client) ZRemRangeByRank(ctx context.Context, key string, start int64, stop int64) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 按排名范围删除成员
	return c.rdb.ZRemRangeByRank(ctx, key, start, stop).Err()
}

// ZRangeWithScores 按排名范围获取 ZSet 成员（升序，带分数）
//
// 获取有序集合中指定排名范围内的成员及其分数，按分数从低到高排序。
// 排名从 0 开始，支持负数。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - start: 起始排名（包含）
//   - stop: 结束排名（包含）
//
// 返回值：
//   - []redis.Z: 成员列表，每个元素包含 Score 和 Member
//   - error: 操作失败时的错误信息
func (c *Client) ZRangeWithScores(ctx context.Context, key string, start int64, stop int64) ([]redis.Z, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil, errors.New("redis client not initialized")
	}
	// 按排名范围获取成员（带分数，升序）
	return c.rdb.ZRangeWithScores(ctx, key, start, stop).Result()
}

// Expire 设置键的过期时间
//
// 为指定的键设置过期时间，到期后键会自动删除。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 键名
//   - ttl: 过期时间
//
// 返回值：
//   - error: 操作失败时的错误信息
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 设置键的过期时间
	return c.rdb.Expire(ctx, key, ttl).Err()
}

// ZUnionStore 计算多个 ZSet 的并集并存储到目标 ZSet
//
// 计算多个有序集合的并集，将结果存储到目标有序集合中。
// 可以指定聚合方式（SUM、MIN、MAX）来处理相同成员的分数。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - dst: 目标 ZSet 键名，用于存储并集结果
//   - keys: 参与并集计算的 ZSet 键名列表
//   - aggregate: 聚合方式（"SUM"、"MIN"、"MAX"）
//
// 返回值：
//   - error: 操作失败时的错误信息
func (c *Client) ZUnionStore(ctx context.Context, dst string, keys []string, aggregate string) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 计算并集并存储到目标键
	return c.rdb.ZUnionStore(ctx, dst, &redis.ZStore{
		Keys:      keys,
		Aggregate: aggregate,
	}).Err()
}

// Exists 检查键是否存在
//
// 检查指定的键是否存在于 Redis 中。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 键名
//
// 返回值：
//   - bool: 键存在返回 true，不存在返回 false
//   - error: 操作失败时的错误信息
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return false, nil
	}
	// 检查键是否存在
	n, err := c.rdb.Exists(ctx, key).Result()
	return n > 0, err
}

// ZRevRange 按排名范围获取 ZSet 成员（降序）
//
// 获取有序集合中指定排名范围内的成员，按分数从高到低排序。
// 排名从 0 开始，支持负数。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - start: 起始排名（包含）
//   - stop: 结束排名（包含）
//
// 返回值：
//   - []string: 成员列表，按分数降序排列
//   - error: 操作失败时的错误信息
func (c *Client) ZRevRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil, nil
	}
	// 按排名范围获取成员（降序）
	return c.rdb.ZRevRange(ctx, key, start, stop).Result()
}

// ZRevRangeByScore 按分数范围获取 ZSet 成员（降序，支持分页）
//
// 获取有序集合中指定分数范围内的成员，按分数从高到低排序，
// 支持通过 offset 和 count 进行分页。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: ZSet 的键名
//   - max: 最大分数（"+inf" 表示正无穷）
//   - min: 最小分数（"-inf" 表示负无穷）
//   - offset: 分页偏移量
//   - count: 每页数量
//
// 返回值：
//   - []string: 成员列表，按分数降序排列
//   - error: 操作失败时的错误信息
func (c *Client) ZRevRangeByScore(ctx context.Context, key string, max, min string, offset, count int64) ([]string, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil, nil
	}
	// 按分数范围获取成员（降序，支持分页）
	return c.rdb.ZRevRangeByScore(ctx, key, &redis.ZRangeBy{
		Max:    max,
		Min:    min,
		Offset: offset,
		Count:  count,
	}).Result()
}
