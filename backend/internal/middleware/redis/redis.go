// Package redis 提供 Redis 缓存中间件的封装
//
// 该包实现了与 Redis 的连接管理、缓存操作、分布式锁、ZSet 有序集合等功能，
// 为上层业务提供统一的 Redis 操作接口。
// 主要功能包括：
// - Redis 连接管理与健康检查
// - 键名前缀管理
// - 分布式锁（基于 Lua 脚本实现原子性）
// - 带过期时间的计数器
// - 缓存基本操作（Get/Set/Del/MGet 等）
// - ZSet 有序集合操作
package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"feedsystem_video_go/internal/config"
	"fmt"
	"strconv"
	"time"

	redis "github.com/redis/go-redis/v9"
)

// Client Redis 客户端封装
//
// 封装了 go-redis 客户端，提供带有键名前缀的 Redis 操作接口。
// 所有通过该客户端操作的键都会自动添加前缀，便于多环境隔离和管理。
//
// 字段说明：
//   - rdb: go-redis 原生客户端实例
//   - keyPrefix: 键名前缀，所有键都会自动添加此前缀
type Client struct {
	rdb       *redis.Client
	keyPrefix string
}

// defaultKeyPrefix 默认的键名前缀
const defaultKeyPrefix = "v1:"

// NewClient 创建一个新的 Redis 客户端
//
// 使用已有的 go-redis 客户端和自定义的键名前缀创建封装后的客户端。
//
// 参数：
//   - rdb: go-redis 原生客户端实例
//   - keyPrefix: 键名前缀
//
// 返回值：
//   - *Client: 封装后的 Redis 客户端
func NewClient(rdb *redis.Client, keyPrefix string) *Client {
	return &Client{rdb: rdb, keyPrefix: keyPrefix}
}

// NewFromEnv 根据配置创建 Redis 客户端
//
// 从配置中读取 Redis 连接信息，创建并初始化 Redis 客户端。
// 使用默认的键名前缀 "v1:"。
//
// 参数：
//   - cfg: Redis 配置信息，包含地址、端口、密码、数据库等
//
// 返回值：
//   - *Client: 初始化成功的 Redis 客户端
//   - error: 初始化失败时的错误信息
func NewFromEnv(cfg *config.RedisConfig) (*Client, error) {
	// 创建 go-redis 客户端
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Host + ":" + strconv.Itoa(cfg.Port),
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	return &Client{rdb: rdb, keyPrefix: defaultKeyPrefix}, nil
}

// Close 关闭 Redis 客户端连接
//
// 安全地关闭 Redis 连接，防止资源泄漏。
// 如果客户端未初始化，则直接返回 nil。
//
// 返回值：
//   - error: 关闭连接时的错误信息
func (c *Client) Close() error {
	// 安全检查：客户端未初始化直接返回
	if c == nil || c.rdb == nil {
		return nil
	}
	// 关闭连接
	return c.rdb.Close()
}

// Ping 检查 Redis 连接是否正常
//
// 发送 PING 命令到 Redis 服务端，检测连接是否健康。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//
// 返回值：
//   - error: 连接异常时的错误信息，连接正常返回 nil
func (c *Client) Ping(ctx context.Context) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return errors.New("redis client not initialized")
	}
	// 发送 PING 命令
	return c.rdb.Ping(ctx).Err()
}

// IsMiss 判断错误是否为 Redis 键不存在的错误
//
// 用于区分 Redis 缓存未命中和其他错误类型。
//
// 参数：
//   - err: Redis 操作返回的错误
//
// 返回值：
//   - bool: 如果是键不存在错误返回 true，否则返回 false
func IsMiss(err error) bool {
	return err == redis.Nil
}

// Key 生成带前缀的 Redis 键名
//
// 根据格式化字符串和参数生成完整的 Redis 键名，自动添加键名前缀。
//
// 参数：
//   - format: 键名格式化字符串
//   - args: 格式化参数
//
// 返回值：
//   - string: 带前缀的完整键名
func (c *Client) Key(format string, args ...any) string {
	// 获取键名前缀（处理客户端为空的情况）
	prefix := ""
	if c != nil {
		prefix = c.keyPrefix
	}
	// 拼接前缀和格式化后的键名
	return prefix + fmt.Sprintf(format, args...)
}

// randToken 生成指定长度的随机令牌
//
// 使用加密安全的随机数生成器生成十六进制编码的随机令牌，
// 用于分布式锁的令牌标识。
//
// 参数：
//   - n: 随机字节数，最终生成的字符串长度为 2*n
//
// 返回值：
//   - string: 十六进制编码的随机字符串
//   - error: 随机数生成失败时的错误信息
func randToken(n int) (string, error) {
	// 分配随机字节缓冲区
	b := make([]byte, n)
	// 读取加密安全的随机字节
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	// 编码为十六进制字符串
	return hex.EncodeToString(b), nil
}

// Lock 尝试获取分布式锁
//
// 使用 SETNX 命令尝试获取分布式锁，如果获取成功则返回唯一的令牌。
// 令牌用于后续释放锁时的身份验证，防止误删其他客户端的锁。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 锁的键名
//   - ttl: 锁的过期时间
//
// 返回值：
//   - token: 锁令牌，获取成功时返回，用于解锁
//   - ok: 是否成功获取锁
//   - err: 操作失败时的错误信息
func (c *Client) Lock(ctx context.Context, key string, ttl time.Duration) (token string, ok bool, err error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return "", false, nil
	}
	// 生成随机锁令牌
	token, err = randToken(16)
	if err != nil {
		return "", false, err
	}
	// 尝试设置锁（SETNX + 过期时间）
	ok, err = c.rdb.SetNX(ctx, key, token, ttl).Result()
	return token, ok, err
}

// unlockScript 释放锁的 Lua 脚本
//
// 保证释放锁的原子性：先检查锁的令牌是否匹配，只有匹配才删除锁。
// 防止误删其他客户端持有的锁。
var unlockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`)

// incrementWithExpireScript 带过期时间的自增计数器 Lua 脚本
//
// 原子性地执行自增操作，如果是第一次自增（计数为 1），
// 则设置过期时间。保证计数器的过期时间只在首次设置。
var incrementWithExpireScript = redis.NewScript(`
local count = redis.call("INCR", KEYS[1])
if count == 1 then
  redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return count
`)

// Unlock 释放分布式锁
//
// 使用 Lua 脚本原子性地释放锁，只有令牌匹配时才会删除锁。
// 这样可以防止误删其他客户端持有的锁。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 锁的键名
//   - token: 锁令牌，必须与加锁时返回的令牌一致
//
// 返回值：
//   - error: 释放锁失败时的错误信息
func (c *Client) Unlock(ctx context.Context, key string, token string) error {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return nil
	}
	// 执行 Lua 脚本释放锁
	_, err := unlockScript.Run(ctx, c.rdb, []string{key}, token).Result()
	return err
}

// IncrementWithExpire 带过期时间的原子自增计数器
//
// 使用 Lua 脚本实现原子性的自增操作，如果是第一次自增则设置过期时间。
// 适用于限流、计数等场景。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - key: 计数器键名
//   - expire: 过期时间，仅在第一次自增时设置
//
// 返回值：
//   - int64: 自增后的计数值
//   - error: 操作失败时的错误信息
func (c *Client) IncrementWithExpire(ctx context.Context, key string, expire time.Duration) (int64, error) {
	// 检查客户端是否已初始化
	if c == nil || c.rdb == nil {
		return 0, nil
	}
	// 执行 Lua 脚本进行带过期的自增
	return incrementWithExpireScript.Run(
		ctx,
		c.rdb,
		[]string{key},
		expire.Milliseconds(),
	).Int64()
}
