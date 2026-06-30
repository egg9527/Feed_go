// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/jwt"

	"github.com/gin-gonic/gin"
)

// VideoHandler 视频 HTTP 处理器，处理视频相关的 HTTP 请求，
// 包括视频发布、删除、查询、上传视频文件和封面等。
type VideoHandler struct {
	// service 视频业务逻辑层
	service *VideoService
	// accountService 账号服务，用于获取用户信息
	accountService *account.AccountService
}

// NewVideoHandler 创建并返回一个新的视频 HTTP 处理器实例。
//
// 参数:
//   - service: 视频业务逻辑层指针
//   - accountService: 账号服务指针
//
// 返回值:
//   - *VideoHandler: 视频 HTTP 处理器指针
func NewVideoHandler(service *VideoService, accountService *account.AccountService) *VideoHandler {
	return &VideoHandler{service: service, accountService: accountService}
}

// PublishVideo 发布视频，从 JWT 中获取当前用户信息，创建视频记录。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) PublishVideo(c *gin.Context) {
	// 绑定请求参数
	var req PublishVideoRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 从 JWT 中获取用户ID
	authorId, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 从 JWT 中获取用户名
	username, err := jwt.GetUsername(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 构造视频对象
	video := &Video{
		AuthorID:    authorId,
		Username:    username,
		Title:       req.Title,
		Description: req.Description,
		PlayURL:     req.PlayURL,
		CoverURL:    req.CoverURL,
		CreateTime:  time.Now(),
	}
	// 调用业务层发布视频
	if err := vh.service.Publish(c.Request.Context(), video); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, video)
}

// UploadVideo 上传视频文件，支持 mp4 格式，最大 200MB。
// 文件按用户ID和日期分目录存储，文件名使用随机十六进制字符串。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) UploadVideo(c *gin.Context) {
	// 从 JWT 中获取用户ID
	authorId, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 获取上传的文件
	f, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing file"})
		return
	}

	// 校验文件大小（最大 200MB）
	const maxSize = 200 << 20
	if f.Size <= 0 || f.Size > maxSize {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid file size"})
		return
	}

	// 校验文件格式（仅支持 mp4）
	ext := strings.ToLower(filepath.Ext(f.Filename))
	if ext != ".mp4" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only .mp4 is allowed"})
		return
	}

	// 按日期和用户ID组织存储目录
	date := time.Now().Format("20060102")
	relDir := filepath.Join("videos", fmt.Sprintf("%d", authorId), date)
	root := filepath.Join(".run", "uploads")
	absDir := filepath.Join(root, relDir)
	// 创建目录
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 生成随机文件名
	filename, err := randHex(16)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate filename"})
		return
	}
	filename = filename + ext
	absPath := filepath.Join(absDir, filename)

	// 保存上传文件
	if err := c.SaveUploadedFile(f, absPath); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 构造访问 URL
	urlPath := path.Join("/static", "videos", fmt.Sprintf("%d", authorId), date, filename)

	c.JSON(http.StatusOK, gin.H{
		"url":      buildAbsoluteURL(c, urlPath),
		"play_url": buildAbsoluteURL(c, urlPath),
	})
}

// UploadCover 上传视频封面图，支持 jpg/jpeg/png/webp 格式，最大 10MB。
// 文件按用户ID和日期分目录存储，文件名使用随机十六进制字符串。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) UploadCover(c *gin.Context) {
	// 从 JWT 中获取用户ID
	authorId, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 获取上传的文件
	f, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing file"})
		return
	}

	// 校验文件大小（最大 10MB）
	const maxSize = 10 << 20
	if f.Size <= 0 || f.Size > maxSize {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid file size"})
		return
	}

	// 校验文件格式
	ext := strings.ToLower(filepath.Ext(f.Filename))
	switch ext {
	case ".jpg", ".jpeg", ".png", ".webp":
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "only .jpg/.jpeg/.png/.webp is allowed"})
		return
	}

	// 按日期和用户ID组织存储目录
	date := time.Now().Format("20060102")
	relDir := filepath.Join("covers", fmt.Sprintf("%d", authorId), date)
	root := filepath.Join(".run", "uploads")
	absDir := filepath.Join(root, relDir)
	// 创建目录
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 生成随机文件名
	filename, err := randHex(16)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate filename"})
		return
	}
	filename = filename + ext
	absPath := filepath.Join(absDir, filename)

	// 保存上传文件
	if err := c.SaveUploadedFile(f, absPath); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 构造访问 URL
	urlPath := path.Join("/static", "covers", fmt.Sprintf("%d", authorId), date, filename)

	c.JSON(http.StatusOK, gin.H{
		"url":       buildAbsoluteURL(c, urlPath),
		"cover_url": buildAbsoluteURL(c, urlPath),
	})
}

// randHex 生成指定长度的随机十六进制字符串。
//
// 参数:
//   - n: 随机字节数
//
// 返回值:
//   - string: 十六进制字符串（长度为 2*n）
//   - error: 生成失败时返回错误信息
func randHex(n int) (string, error) {
	b := make([]byte, n)
	// 读取安全随机字节
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("rand.Read: %w", err)
	}
	// 转换为十六进制字符串
	return hex.EncodeToString(b), nil
}

// buildAbsoluteURL 根据请求上下文构建绝对 URL。
// 优先使用 X-Forwarded-Proto 头确定协议，其次根据请求 TLS 状态。
//
// 参数:
//   - c: Gin 上下文对象
//   - p: URL 路径
//
// 返回值:
//   - string: 完整的绝对 URL
func buildAbsoluteURL(c *gin.Context, p string) string {
	// 默认使用 http
	scheme := "http"
	// 如果请求是 HTTPS，则使用 https
	if c.Request.TLS != nil {
		scheme = "https"
	}
	// 优先使用 X-Forwarded-Proto 头（反向代理场景）
	if xf := c.GetHeader("X-Forwarded-Proto"); xf != "" {
		scheme = xf
	}
	return fmt.Sprintf("%s://%s%s", scheme, c.Request.Host, p)
}

// DeleteVideo 删除视频，仅允许视频作者本人删除。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) DeleteVideo(c *gin.Context) {
	// 绑定请求参数
	var req DeleteVideoRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 从 JWT 中获取用户ID
	authorId, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 调用业务层删除视频
	if err := vh.service.Delete(c.Request.Context(), req.ID, authorId); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "video deleted"})
}

// ListByAuthorID 根据作者ID查询视频列表。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) ListByAuthorID(c *gin.Context) {
	// 绑定请求参数
	var req ListByAuthorIDRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 调用业务层查询视频列表
	videos, err := vh.service.ListByAuthorID(c.Request.Context(), req.AuthorID)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 确保返回空数组而非 nil
	if videos == nil {
		videos = []Video{}
	}
	c.JSON(200, videos)
}

// GetDetail 获取视频详情。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) GetDetail(c *gin.Context) {
	// 绑定请求参数
	var req GetDetailRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 调用业务层获取视频详情
	video, err := vh.service.GetDetail(c.Request.Context(), req.ID)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, video)
}

// UpdateLikesCount 更新视频点赞数（内部接口）。
//
// 参数:
//   - c: Gin 上下文对象
func (vh *VideoHandler) UpdateLikesCount(c *gin.Context) {
	// 绑定请求参数
	var req UpdateLikesCountRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 调用业务层更新点赞数
	if err := vh.service.UpdateLikesCount(c.Request.Context(), req.ID, req.LikesCount); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "likes count updated"})
}
