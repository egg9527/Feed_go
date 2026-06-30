// Package ratelimit 提供基于 Redis 的滑动窗口限流中间件。
// 支持按 IP、按用户账号等多种限流维度，可灵活配置限流阈值和时间窗口。
package ratelimit

import (
	jwt "feedsystem_video_go/internal/middleware/jwt"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// KeyFunc 定义限流键生成函数类型。
// 从 Gin 上下文中提取用于限流的标识（如 IP、用户 ID 等）。
//
// 返回值：
//   - string: 限流标识字符串
//   - bool: 是否成功获取到有效标识，false 则不限流直接放行
type KeyFunc func(*gin.Context) (string, bool)

// Limit 创建一个基于 Redis 的限流中间件。
// 使用计数器 + 过期时间的方式实现滑动窗口限流。
//
// 参数：
//   - cache: Redis 缓存客户端，为 nil 时直接放行不限流
//   - keyPrefix: 限流键前缀，用于区分不同的限流场景
//   - maxRequests: 时间窗口内允许的最大请求数
//   - window: 时间窗口大小
//   - keyFunc: 限流键生成函数，决定按什么维度限流
//
// 返回值：
//   - gin.HandlerFunc: Gin 中间件处理函数
func Limit(
	cache *rediscache.Client,
	keyPrefix string,
	maxRequests int64,
	window time.Duration,
	keyFunc KeyFunc,
) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 参数不合法或未启用缓存，直接放行
		if cache == nil || keyFunc == nil || maxRequests <= 0 || window <= 0 {
			c.Next()
			return
		}

		// 获取限流主体（如 IP 或用户 ID）
		subject, ok := keyFunc(c)
		if !ok {
			// 无法获取限流主体，直接放行
			c.Next()
			return
		}

		// 构造 Redis 限流键
		key := buildKey(keyPrefix, subject)

		// 原子性递增计数并设置过期时间
		count, err := cache.IncrementWithExpire(c.Request.Context(), key, window)
		if err != nil {
			// Redis 操作失败，为了可用性直接放行
			c.Next()
			return
		}

		// 超过限流阈值，返回 429
		if count > maxRequests {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "too many requests",
			})
			return
		}

		// 未超过阈值，继续处理请求
		c.Next()
	}
}

// buildKey 构造 Redis 限流键。
// 格式：feedsystem:ratelimit:<keyPrefix>:<subject>
//
// 参数：
//   - keyPrefix: 限流键前缀
//   - subject: 限流主体标识
//
// 返回值：
//   - string: 完整的 Redis 键
func buildKey(keyPrefix, subject string) string {
	// 清理前缀空格，为空时使用默认值
	keyPrefix = strings.TrimSpace(keyPrefix)
	if keyPrefix == "" {
		keyPrefix = "default"
	}
	return fmt.Sprintf("feedsystem:ratelimit:%s:%s", keyPrefix, strings.TrimSpace(subject))
}

// KeyByIP 按客户端 IP 进行限流的 KeyFunc。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - string: 客户端 IP 地址
//   - bool: 是否成功获取到 IP
func KeyByIP(c *gin.Context) (string, bool) {
	ip := strings.TrimSpace(c.ClientIP())
	if ip == "" {
		return "", false
	}
	return ip, true
}

// KeyByAccount 按登录用户账号 ID 进行限流的 KeyFunc。
// 需要在 JWT 认证中间件之后使用。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - string: 用户账号 ID 的字符串形式
//   - bool: 是否成功获取到账号 ID
func KeyByAccount(c *gin.Context) (string, bool) {
	accountID, err := jwt.GetAccountID(c)
	if err != nil || accountID == 0 {
		return "", false
	}
	return strconv.FormatUint(uint64(accountID), 10), true
}
