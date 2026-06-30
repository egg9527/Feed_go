// Package jwt 提供基于 Gin 框架的 JWT 认证中间件。
// 该包实现了强认证和软认证两种模式，并支持 Redis 缓存加速和数据库兜底验证。
package jwt

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/auth"
	rediscache "feedsystem_video_go/internal/middleware/redis"

	"github.com/gin-gonic/gin"
)

// JWTAuth 强 JWT 认证中间件。
// 验证请求头中的 Bearer Token，并确保其与存储的 Token 一致，防止已撤销的 Token 被使用。
// 若认证失败则直接返回 401 并终止请求。
//
// 参数：
//   - accountRepo: 账号 Repository，用于从数据库查询 Token
//   - cache: Redis 缓存客户端，用于加速 Token 验证
//
// 返回值：
//   - gin.HandlerFunc: Gin 中间件处理函数
func JWTAuth(accountRepo *account.AccountRepository, cache *rediscache.Client) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 从请求头获取 Authorization 字段
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing authorization header"})
			return
		}

		// 解析 Bearer Token 格式："Bearer <token>"
		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid authorization header"})
			return
		}

		tokenString := parts[1]

		// 解析并验证 JWT 令牌
		claims, err := auth.ParseToken(tokenString)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid or expired token"})
			return
		}
		// 验证 Token 是否被撤销，并将用户信息存入上下文
		check(c, claims, tokenString, accountRepo, cache)
	}
}

// SoftJWTAuth 软 JWT 认证中间件。
// 与 JWTAuth 类似，但如果请求中没有 Authorization 头，则直接放行，不返回错误。
// 适用于公开接口但希望在用户已登录时获取用户信息的场景。
//
// 参数：
//   - accountRepo: 账号 Repository，用于从数据库查询 Token
//   - cache: Redis 缓存客户端，用于加速 Token 验证
//
// 返回值：
//   - gin.HandlerFunc: Gin 中间件处理函数
func SoftJWTAuth(accountRepo *account.AccountRepository, cache *rediscache.Client) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 从请求头获取 Authorization 字段
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" {
			// 没有认证头，直接放行（软认证）
			c.Next()
			return
		}

		// 解析 Bearer Token 格式："Bearer <token>"
		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid authorization header"})
			return
		}

		tokenString := parts[1]

		// 解析并验证 JWT 令牌
		claims, err := auth.ParseToken(tokenString)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid or expired token"})
			return
		}

		// 验证 Token 是否被撤销，并将用户信息存入上下文
		check(c, claims, tokenString, accountRepo, cache)
	}
}

// check 验证 Token 是否有效且未被撤销，并将用户信息存入 Gin 上下文。
// 优先从 Redis 缓存验证，缓存未命中则查询数据库，验证通过后回写缓存。
//
// 参数：
//   - c: Gin 上下文
//   - claims: JWT 声明信息
//   - tokenString: 原始 Token 字符串
//   - accountRepo: 账号 Repository
//   - cache: Redis 缓存客户端
func check(c *gin.Context, claims *auth.Claims, tokenString string, accountRepo *account.AccountRepository, cache *rediscache.Client) {
	// 构造 Redis 缓存键
	key := cache.Key("account:%d", claims.AccountID)

	// 先查 Redis 缓存
	if cache != nil {
		// 设置 50ms 超时，避免缓存故障影响整体性能
		cacheCtx, cancel := context.WithTimeout(c.Request.Context(), 50*time.Millisecond)
		defer cancel()

		b, err := cache.GetBytes(cacheCtx, key)
		if err == nil {
			// 比较缓存中的 Token 与请求 Token 是否一致
			if string(b) != tokenString {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "token has been revoked"})
				return
			}
			// 验证通过，将用户信息存入上下文
			c.Set("accountID", claims.AccountID)
			c.Set("username", claims.Username)
			c.Next()
			return
		}
	}

	// Redis 故障/未启用：查 DB 兜底
	accountInfo, err := accountRepo.FindByID(c.Request.Context(), claims.AccountID)
	// 数据库查询失败、Token 为空或不匹配，均视为 Token 已撤销
	if err != nil || accountInfo.Token == "" || accountInfo.Token != tokenString {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "token has been revoked"})
		return
	}

	// 验证通过，回写 Redis 缓存（有效期 24 小时）
	if cache != nil {
		cacheCtx, cancel := context.WithTimeout(c.Request.Context(), 50*time.Millisecond)
		defer cancel()

		if err := cache.SetBytes(cacheCtx, key, []byte(tokenString), 24*time.Hour); err != nil {
			log.Printf("failed to set cache: %v", err)
		}
	}

	// 将用户信息存入上下文并继续处理
	c.Set("accountID", claims.AccountID)
	c.Set("username", claims.Username)
	c.Next()

}

// GetAccountID 从 Gin 上下文中获取当前登录用户的账号 ID。
// 需在 JWT 认证中间件之后使用。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - uint: 用户账号 ID
//   - error: 获取失败时返回的错误（未登录或类型错误）
func GetAccountID(c *gin.Context) (uint, error) {
	uidValue, exists := c.Get("accountID")
	if !exists {
		return 0, errors.New("accountID not found")
	}

	accountID, ok := uidValue.(uint)
	if !ok {
		return 0, errors.New("accountID has invalid type")
	}

	return accountID, nil
}

// GetUsername 从 Gin 上下文中获取当前登录用户的用户名。
// 需在 JWT 认证中间件之后使用。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - string: 用户名
//   - error: 获取失败时返回的错误（未登录或类型错误）
func GetUsername(c *gin.Context) (string, error) {
	val, exists := c.Get("username")
	if !exists {
		return "", errors.New("username not found")
	}

	username, ok := val.(string)
	if !ok {
		return "", errors.New("username has invalid type")
	}

	return username, nil
}
