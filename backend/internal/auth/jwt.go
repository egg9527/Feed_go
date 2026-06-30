// Package auth 提供 JWT 令牌生成、解析和验证功能。
// 该包实现了基于 HS256 算法的 JWT 认证机制，以及刷新令牌的生成。
package auth

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var cachedSecret []byte

// jwtSecret 获取 JWT 签名密钥。
// 优先从环境变量 JWT_SECRET 中读取，若未设置则生成随机密钥。
// 密钥会被缓存，确保整个进程生命周期内使用同一密钥。
//
// 返回值：
//   - []byte: JWT 签名密钥的字节数组
func jwtSecret() []byte {
	if cachedSecret != nil {
		return cachedSecret
	}
	secret := os.Getenv("JWT_SECRET")
	if secret == "" {
		b := make([]byte, 32)
		if _, err := rand.Read(b); err != nil {
			log.Printf("FATAL: cannot generate JWT secret: %v", err)
			cachedSecret = []byte("fallback-unsafe-key-change-me")
			return cachedSecret
		}
		secret = hex.EncodeToString(b)
		log.Printf("WARNING: JWT_SECRET not set, generated random key. All tokens invalid on restart.")
	}
	cachedSecret = []byte(secret)
	return cachedSecret
}

// Claims 定义 JWT 的自定义声明结构。
// 包含用户账号信息和标准 JWT 声明。
//
// 字段：
//   - AccountID: 用户账号 ID
//   - Username: 用户名
//   - RegisteredClaims: JWT 标准声明（过期时间、签发时间等）
type Claims struct {
	AccountID uint   `json:"account_id"`
	Username  string `json:"username"`
	jwt.RegisteredClaims
}

// GenerateToken 生成访问令牌（Access Token）。
// 使用 HS256 算法签名，有效期为 15 分钟。
//
// 参数：
//   - accountID: 用户账号 ID
//   - username: 用户名
//
// 返回值：
//   - string: 签名字符串形式的 JWT 令牌
//   - error: 生成失败时返回的错误
func GenerateToken(accountID uint, username string) (string, error) {
	now := time.Now()

	// 构造 JWT 声明
	claims := Claims{
		AccountID: accountID,
		Username:  username,
		RegisteredClaims: jwt.RegisteredClaims{
			// 过期时间：当前时间 + 15 分钟
			ExpiresAt: jwt.NewNumericDate(now.Add(15 * time.Minute)),
			// 签发时间
			IssuedAt: jwt.NewNumericDate(now),
			// 生效时间
			NotBefore: jwt.NewNumericDate(now),
		},
	}

	// 使用 HS256 算法创建令牌
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)

	// 签名并返回字符串形式
	return token.SignedString(jwtSecret())
}

// GenerateRefreshToken 生成刷新令牌（Refresh Token）。
// 生成 32 字节的随机十六进制字符串，用于刷新访问令牌。
//
// 参数：
//   - accountID: 用户账号 ID（当前未使用，保留用于扩展）
//
// 返回值：
//   - string: 刷新令牌字符串
//   - error: 生成失败时返回的错误
func GenerateRefreshToken(accountID uint) (string, error) {
	// 生成 32 字节随机数
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	// 转换为十六进制字符串
	return hex.EncodeToString(b), nil
}

// ParseToken 解析并验证 JWT 令牌。
// 验证签名算法是否为 HS256，并校验签名有效性。
//
// 参数：
//   - tokenString: JWT 令牌字符串
//
// 返回值：
//   - *Claims: 解析后的声明信息
//   - error: 解析或验证失败时返回的错误
func ParseToken(tokenString string) (*Claims, error) {
	// 解析令牌并验证签名
	token, err := jwt.ParseWithClaims(
		tokenString,
		&Claims{},
		// 密钥解析函数，同时验证签名算法
		func(token *jwt.Token) (interface{}, error) {
			// 确保使用的是 HS256 签名算法，防止算法切换攻击
			if token.Method == nil || token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
				return nil, errors.New("unexpected signing method")
			}
			return jwtSecret(), nil
		},
	)
	if err != nil {
		return nil, err
	}

	// 类型断言并验证令牌有效性
	claims, ok := token.Claims.(*Claims)
	if !ok || !token.Valid {
		return nil, jwt.ErrTokenInvalidClaims
	}

	return claims, nil
}
