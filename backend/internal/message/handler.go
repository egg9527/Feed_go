// Package message 提供私信（消息）相关的完整业务实现。
//
// 本文件集成了私信模块的数据访问层（Repository）、
// 业务逻辑层（Service）和 HTTP 接口层（Handler），
// 实现了消息发送、消息列表查询等核心功能。
package message

import (
	"context"
	"errors"
	"strings"
	"time"

	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/jwt"
	"net/http"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Repository 是私信模块的数据访问仓库。
//
// 该结构体封装了所有与私信消息相关的数据库操作，
// 包括自动建表、发送消息、查询消息列表等。
type Repository struct{ db *gorm.DB }

// Service 是私信模块的业务逻辑服务层。
//
// 该结构体封装了私信相关的业务逻辑，
// 目前为轻量实现，直接调用 repository 层。
type Service struct{ repo *Repository }

// Handler 是私信模块的 HTTP 请求处理器。
//
// 该结构体负责处理所有与私信相关的 HTTP 请求，
// 进行参数解析、用户身份认证、调用 service 层业务逻辑，
// 并将结果以 JSON 格式返回给客户端。
type Handler struct{ service *Service }

// NewRepository 创建并返回一个新的 Repository 实例。
//
// 参数:
//   - db: gorm 数据库连接实例
//
// 返回值:
//   - *Repository: 初始化后的私信数据仓库指针
func NewRepository(db *gorm.DB) *Repository { return &Repository{db: db} }

// NewService 创建并返回一个新的 Service 实例。
//
// 参数:
//   - repo: 私信数据仓库指针
//
// 返回值:
//   - *Service: 初始化后的私信服务指针
func NewService(repo *Repository) *Service { return &Service{repo: repo} }

// NewHandler 创建并返回一个新的 Handler 实例。
//
// 参数:
//   - service: 私信服务层指针
//
// 返回值:
//   - *Handler: 初始化后的私信处理器指针
func NewHandler(service *Service) *Handler { return &Handler{service: service} }

// AutoMigrate 自动迁移私信消息表结构。
//
// 根据 Message 结构体自动创建或更新数据库表结构。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *Repository) AutoMigrate(ctx context.Context) error {
	return r.db.WithContext(ctx).AutoMigrate(&Message{})
}

// Send 发送一条私信消息。
//
// 对消息内容进行去空白校验，设置创建时间后持久化到数据库。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - m: 消息实体指针，包含发送者、接收者和内容
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *Repository) Send(ctx context.Context, m *Message) error {
	// 去除消息内容首尾空白字符
	m.Content = strings.TrimSpace(m.Content)
	// 校验消息内容不能为空
	if m.Content == "" {
		return errors.New("content is required")
	}
	// 设置消息创建时间
	m.CreatedAt = time.Now()
	return r.db.WithContext(ctx).Create(m).Error
}

// List 查询两个用户之间的聊天消息列表（按时间倒序，最多 limit 条）。
//
// 查询当前用户与指定用户之间的所有互发消息，
// 按创建时间倒序排列，返回最新的 limit 条消息。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - userID: 当前用户ID
//   - peerID: 对方用户ID
//   - limit: 返回的最大消息条数
//
// 返回值:
//   - []Message: 消息列表（按创建时间倒序）
//   - error: 查询出错时返回对应的错误信息
func (r *Repository) List(ctx context.Context, userID, peerID uint, limit int) ([]Message, error) {
	var msgs []Message
	// 查询两个用户之间互发的消息（我发给对方 + 对方发给我）
	err := r.db.WithContext(ctx).
		Where("(from_id = ? AND to_id = ?) OR (from_id = ? AND to_id = ?)", userID, peerID, peerID, userID).
		Order("created_at desc").
		Limit(limit).
		Find(&msgs).Error
	return msgs, err
}

// Send 处理发送私信的 HTTP 请求。
//
// 接口流程：
//  1. 从 JWT 中获取当前登录用户 ID（发送者）
//  2. 解析请求体中的发送请求参数
//  3. 校验接收者 ID 和消息内容合法性
//  4. 调用 repository 层发送消息
//  5. 返回发送成功的消息
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *Handler) Send(c *gin.Context) {
	// 从 JWT 中获取当前登录用户 ID（发送者）
	fromID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	// 解析请求体参数
	var req SendRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// 校验接收者 ID 和消息内容不能为空
	if req.ToID == 0 || strings.TrimSpace(req.Content) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "to_id and content are required"})
		return
	}
	// 构建消息实体
	m := &Message{FromID: fromID, ToID: req.ToID, Content: req.Content}
	// 调用 repository 层发送消息
	if err := h.service.repo.Send(c.Request.Context(), m); err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, m)
}

// List 处理获取聊天消息列表的 HTTP 请求。
//
// 查询当前登录用户与指定用户之间的聊天记录（最多 50 条，按时间倒序）。
//
// 接口流程：
//  1. 从 JWT 中获取当前登录用户 ID
//  2. 解析请求体参数
//  3. 校验对方用户 ID 合法性
//  4. 调用 repository 层查询消息列表
//  5. 返回消息列表
//
// 参数:
//   - c: Gin 上下文对象，包含请求和响应信息
func (h *Handler) List(c *gin.Context) {
	// 从 JWT 中获取当前登录用户 ID
	userID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	// 解析请求体参数
	var req ListRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// 校验对方用户 ID 不能为空
	if req.PeerID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "peer_id is required"})
		return
	}
	// 查询消息列表（最多 50 条，按时间倒序）
	msgs, err := h.service.repo.List(c.Request.Context(), userID, req.PeerID, 50)
	if err != nil {
		c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
		return
	}
	// 确保返回值不为 nil，避免前端解析问题
	if msgs == nil {
		msgs = []Message{}
	}
	c.JSON(http.StatusOK, ListResponse{Messages: msgs})
}
