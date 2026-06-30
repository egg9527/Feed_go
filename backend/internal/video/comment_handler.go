// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/jwt"

	"github.com/gin-gonic/gin"
)

// CommentHandler 评论 HTTP 处理器，处理评论相关的 HTTP 请求，
// 包括发布评论、删除评论和查询评论列表等。
type CommentHandler struct {
	// service 评论业务逻辑层
	service *CommentService
	// accountService 账号服务，用于获取用户信息
	accountService *account.AccountService
}

// NewCommentHandler 创建并返回一个新的评论 HTTP 处理器实例。
//
// 参数:
//   - service: 评论业务逻辑层指针
//   - accountService: 账号服务指针
//
// 返回值:
//   - *CommentHandler: 评论 HTTP 处理器指针
func NewCommentHandler(service *CommentService, accountService *account.AccountService) *CommentHandler {
	return &CommentHandler{service: service, accountService: accountService}
}

// PublishComment 发布评论，从 JWT 中获取当前用户信息。
//
// 参数:
//   - c: Gin 上下文对象
func (h *CommentHandler) PublishComment(c *gin.Context) {
	// 绑定请求参数
	var req PublishCommentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验评论内容
	if req.Content == "" {
		c.JSON(400, gin.H{"error": "content is required"})
		return
	}
	// 校验视频ID
	if req.VideoID <= 0 {
		c.JSON(400, gin.H{"error": "video_id is required"})
		return
	}
	// 从 JWT 中获取用户ID
	authorId, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 查询用户信息
	user, err := h.accountService.FindByID(c.Request.Context(), authorId)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 构造评论对象
	comment := &Comment{
		Username: user.Username,
		VideoID:  req.VideoID,
		AuthorID: authorId,
		Content:  req.Content,
	}
	// 调用业务层发布评论
	if err := h.service.Publish(c.Request.Context(), comment); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "comment published successfully"})
}

// DeleteComment 删除评论，仅允许评论作者本人删除。
//
// 参数:
//   - c: Gin 上下文对象
func (h *CommentHandler) DeleteComment(c *gin.Context) {
	// 绑定请求参数
	var req DeleteCommentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 从 JWT 中获取用户ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验评论ID
	if req.CommentID <= 0 {
		c.JSON(400, gin.H{"error": "comment_id is required"})
		return
	}
	// 调用业务层删除评论
	if err := h.service.Delete(c.Request.Context(), req.CommentID, accountID); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{"message": "comment deleted successfully"})
}

// GetAllComments 获取视频的所有评论列表。
//
// 参数:
//   - c: Gin 上下文对象
func (h *CommentHandler) GetAllComments(c *gin.Context) {
	// 绑定请求参数
	var req GetAllCommentsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验视频ID
	if req.VideoID == 0 {
		c.JSON(400, gin.H{"error": "video_id is required"})
		return
	}
	// 调用业务层查询评论列表
	comments, err := h.service.GetAll(c.Request.Context(), req.VideoID)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 确保返回空数组而非 nil
	if comments == nil {
		comments = []Comment{}
	}
	c.JSON(200, comments)
}
