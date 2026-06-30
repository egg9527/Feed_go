// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/jwt"

	"github.com/gin-gonic/gin"
)

// LikeHandler 点赞 HTTP 处理器，处理点赞相关的 HTTP 请求，
// 包括点赞、取消点赞、查询点赞状态和点赞视频列表等。
type LikeHandler struct {
	// service 点赞业务逻辑层
	service *LikeService
}

// NewLikeHandler 创建并返回一个新的点赞 HTTP 处理器实例。
//
// 参数:
//   - service: 点赞业务逻辑层指针
//
// 返回值:
//   - *LikeHandler: 点赞 HTTP 处理器指针
func NewLikeHandler(service *LikeService) *LikeHandler {
	return &LikeHandler{service: service}
}

// Like 点赞视频，从 JWT 中获取当前用户信息。
//
// 参数:
//   - c: Gin 上下文对象
func (lh *LikeHandler) Like(c *gin.Context) {
	// 绑定请求参数
	var req LikeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验视频ID
	if req.VideoID <= 0 {
		c.JSON(400, gin.H{"error": "video_id is required"})
		return
	}

	// 从 JWT 中获取用户ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 构造点赞对象
	like := &Like{
		VideoID:   req.VideoID,
		AccountID: accountID,
	}
	// 调用业务层执行点赞
	if err := lh.service.Like(c.Request.Context(), like); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "like success"})
}

// Unlike 取消点赞，从 JWT 中获取当前用户信息。
//
// 参数:
//   - c: Gin 上下文对象
func (lh *LikeHandler) Unlike(c *gin.Context) {
	// 绑定请求参数
	var req LikeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验视频ID
	if req.VideoID <= 0 {
		c.JSON(400, gin.H{"error": "video_id is required"})
		return
	}

	// 从 JWT 中获取用户ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 构造点赞对象
	like := &Like{
		VideoID:   req.VideoID,
		AccountID: accountID,
	}
	// 调用业务层取消点赞
	if err := lh.service.Unlike(c.Request.Context(), like); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "unlike success"})
}

// IsLiked 查询当前用户是否已点赞指定视频。
//
// 参数:
//   - c: Gin 上下文对象
func (lh *LikeHandler) IsLiked(c *gin.Context) {
	// 绑定请求参数
	var req LikeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验视频ID
	if req.VideoID <= 0 {
		c.JSON(400, gin.H{"error": "video_id is required"})
		return
	}

	// 从 JWT 中获取用户ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 调用业务层查询点赞状态
	isLiked, err := lh.service.IsLiked(c.Request.Context(), req.VideoID, accountID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"is_liked": isLiked})
}

// ListMyLikedVideos 查询当前用户点赞过的视频列表。
//
// 参数:
//   - c: Gin 上下文对象
func (lh *LikeHandler) ListMyLikedVideos(c *gin.Context) {
	// 从 JWT 中获取用户ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 调用业务层查询点赞视频列表
	videos, err := lh.service.ListLikedVideos(c.Request.Context(), accountID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	// 确保返回空数组而非 nil
	if videos == nil {
		videos = []Video{}
	}
	c.JSON(200, videos)
}
