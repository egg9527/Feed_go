// Package social 提供社交（关注）相关的 HTTP 接口处理层实现。
//
// 本文件实现了 SocialHandler，负责处理社交模块的 HTTP 请求，
// 包括关注、取关、获取粉丝列表、获取关注列表、获取统计数据等接口。
package social

import (
	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/jwt"
	"net/http"

	"github.com/gin-gonic/gin"
)

// SocialHandler 是社交模块的 HTTP 请求处理器。
//
// 该结构体负责处理所有与社交相关的 HTTP 请求，
// 进行参数解析、用户身份认证、调用 service 层业务逻辑，
// 并将结果以 JSON 格式返回给客户端。
type SocialHandler struct {
	// service 社交服务层实例
	service *SocialService
}

// NewSocialHandler 创建并返回一个新的 SocialHandler 实例。
//
// 参数:
//   - service: 社交服务层指针
//
// 返回值:
//   - *SocialHandler: 初始化后的社交处理器指针
func NewSocialHandler(service *SocialService) *SocialHandler {
	return &SocialHandler{service: service}
}

// Follow 处理关注博主的 HTTP 请求。
//
// 接口流程：
//  1. 解析请求体中的关注请求参数
//  2. 校验博主 ID 合法性
//  3. 从 JWT 中获取当前登录用户 ID（粉丝）
//  4. 调用 service 层执行关注操作
//  5. 返回操作结果
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *SocialHandler) Follow(c *gin.Context) {
	// 解析请求体参数
	var req FollowRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验博主 ID 不能为空
	if req.VloggerID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "vlogger_id is required"})
		return
	}
	// 从 JWT 中获取当前登录用户 ID
	FollowerID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	// 构建关注关系实体
	social := &Social{
		FollowerID: FollowerID,
		VloggerID:  req.VloggerID,
	}
	// 调用 service 层执行关注操作
	if err := h.service.Follow(c.Request.Context(), social); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "followed"})
}

// Unfollow 处理取消关注博主的 HTTP 请求。
//
// 接口流程：
//  1. 解析请求体中的取关请求参数
//  2. 校验博主 ID 合法性
//  3. 从 JWT 中获取当前登录用户 ID（粉丝）
//  4. 调用 service 层执行取关操作
//  5. 返回操作结果
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *SocialHandler) Unfollow(c *gin.Context) {
	// 解析请求体参数
	var req UnfollowRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 校验博主 ID 不能为空
	if req.VloggerID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "vlogger_id is required"})
		return
	}
	// 从 JWT 中获取当前登录用户 ID
	FollowerID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	// 构建关注关系实体
	social := &Social{
		FollowerID: FollowerID,
		VloggerID:  req.VloggerID,
	}
	// 调用 service 层执行取关操作
	if err := h.service.Unfollow(c.Request.Context(), social); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "unfollowed"})
}

// GetAllFollowers 处理获取粉丝列表的 HTTP 请求。
//
// 若请求中未指定博主 ID，则查询当前登录用户的粉丝列表。
//
// 接口流程：
//  1. 解析请求体参数
//  2. 若博主 ID 为空，则从 JWT 中获取当前登录用户 ID
//  3. 调用 service 层查询粉丝列表
//  4. 查询粉丝总数
//  5. 返回粉丝列表和总数
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *SocialHandler) GetAllFollowers(c *gin.Context) {
	// 解析请求体参数
	var req GetAllFollowersRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 确定要查询的博主 ID，若未传则使用当前登录用户 ID
	vloggerID := req.VloggerID
	if vloggerID == 0 {
		accountID, err := jwt.GetAccountID(c)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
			return
		}
		vloggerID = accountID
	}

	// 查询粉丝列表
	followers, err := h.service.GetAllFollowers(c.Request.Context(), vloggerID)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 确保返回值不为 nil，避免前端解析问题
	if followers == nil {
		followers = []*account.Account{}
	}
	// 查询粉丝总数
	followerCount, _ := h.service.CountFollowers(c.Request.Context(), vloggerID)
	c.JSON(http.StatusOK, GetAllFollowersResponse{Followers: followers, FollowerCount: followerCount})
}

// GetAllVloggers 处理获取关注列表的 HTTP 请求。
//
// 若请求中未指定用户 ID，则查询当前登录用户的关注列表。
//
// 接口流程：
//  1. 解析请求体参数
//  2. 若用户 ID 为空，则从 JWT 中获取当前登录用户 ID
//  3. 调用 service 层查询关注的博主列表
//  4. 查询关注总数
//  5. 返回关注列表和总数
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *SocialHandler) GetAllVloggers(c *gin.Context) {
	// 解析请求体参数
	var req GetAllVloggersRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}

	// 确定要查询的用户 ID，若未传则使用当前登录用户 ID
	followerID := req.FollowerID
	if followerID == 0 {
		accountID, err := jwt.GetAccountID(c)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
			return
		}
		followerID = accountID
	}

	// 查询关注的博主列表
	vloggers, err := h.service.GetAllVloggers(c.Request.Context(), followerID)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 确保返回值不为 nil，避免前端解析问题
	if vloggers == nil {
		vloggers = []*account.Account{}
	}
	// 查询关注的博主总数
	vloggerCount, _ := h.service.CountVloggers(c.Request.Context(), followerID)
	c.JSON(http.StatusOK, GetAllVloggersResponse{Vloggers: vloggers, VloggerCount: vloggerCount})
}

// GetCounts 处理获取当前用户社交统计数据的 HTTP 请求。
//
// 返回当前登录用户的粉丝数和关注数。
//
// 接口流程：
//  1. 从 JWT 中获取当前登录用户 ID
//  2. 查询粉丝总数
//  3. 查询关注总数
//  4. 返回统计数据
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *SocialHandler) GetCounts(c *gin.Context) {
	// 从 JWT 中获取当前登录用户 ID
	accountID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	// 查询粉丝总数
	followerCount, _ := h.service.CountFollowers(c.Request.Context(), accountID)
	// 查询关注总数
	vloggerCount, _ := h.service.CountVloggers(c.Request.Context(), accountID)
	c.JSON(http.StatusOK, SocialCounts{FollowerCount: followerCount, VloggerCount: vloggerCount})
}
