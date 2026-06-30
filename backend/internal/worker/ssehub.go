// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"feedsystem_video_go/internal/auth"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// SSEHub SSE（Server-Sent Events）实时推送 Hub，
// 负责管理所有在线用户的 SSE 连接，并向指定用户实时推送通知消息。
// 实现了 NotificationHub 接口。
//
// 字段说明：
//   - mu:      读写锁，保护 clients map 的并发安全
//   - clients: 在线用户映射表，key 为用户ID，value 为该用户的所有 SSE 连接通道
//   - db:      数据库连接实例，用于查询通知历史记录
type SSEHub struct {
	mu      sync.RWMutex
	clients map[uint][]chan *Notification
	db      *gorm.DB
}

// NewSSEHub 创建并返回一个新的 SSEHub 实例。
//
// 参数：
//   - db: 数据库连接实例，用于查询通知历史记录
//
// 返回值：
//   - *SSEHub: 初始化后的 SSE Hub
func NewSSEHub(db *gorm.DB) *SSEHub {
	return &SSEHub{clients: make(map[uint][]chan *Notification), db: db}
}

// Push 向指定用户的所有 SSE 连接推送一条通知。
// 采用非阻塞发送方式，如果通道已满则直接丢弃该消息，
// 避免单个客户端阻塞影响其他用户。
//
// 参数：
//   - userID: 接收通知的用户ID
//   - n:      通知对象
func (h *SSEHub) Push(userID uint, n *Notification) {
	// 读锁保护：遍历 clients map
	h.mu.RLock()
	defer h.mu.RUnlock()
	chs, ok := h.clients[userID]
	if !ok {
		// 用户不在线，直接返回
		return
	}
	// 向该用户的所有连接通道发送通知
	for _, ch := range chs {
		select {
		case ch <- n:
			// 发送成功
		default:
			// 通道已满，丢弃消息（避免阻塞）
		}
	}
}

// Subscribe 为指定用户订阅通知推送，创建一个新的通知通道。
// 该通道会被加入到用户的连接列表中，用于接收实时通知。
//
// 参数：
//   - userID: 订阅通知的用户ID
//
// 返回值：
//   - chan *Notification: 通知接收通道（缓冲区大小为20）
func (h *SSEHub) Subscribe(userID uint) chan *Notification {
	ch := make(chan *Notification, 20)
	// 写锁保护：修改 clients map
	h.mu.Lock()
	h.clients[userID] = append(h.clients[userID], ch)
	h.mu.Unlock()
	return ch
}

// Unsubscribe 取消指定用户的某个通知通道订阅。
// 从用户的连接列表中移除该通道，并关闭通道。
// 如果用户的所有连接都已移除，则从 clients map 中删除该用户。
//
// 参数：
//   - userID: 取消订阅的用户ID
//   - ch:     要取消的通知通道
func (h *SSEHub) Unsubscribe(userID uint, ch chan *Notification) {
	// 写锁保护：修改 clients map
	h.mu.Lock()
	defer h.mu.Unlock()
	chs := h.clients[userID]
	// 遍历查找并移除指定通道
	for i, c := range chs {
		if c == ch {
			// 移除该通道（保持顺序）
			chs = append(chs[:i], chs[i+1:]...)
			if len(chs) == 0 {
				// 用户没有其他连接了，从 map 中删除
				delete(h.clients, userID)
			} else {
				// 更新用户的连接列表
				h.clients[userID] = chs
			}
			// 关闭通道
			close(c)
			return
		}
	}
}

// sseAccountID 从 Gin 上下文中获取当前认证用户的 ID。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - uint: 用户ID（获取失败时返回0）
//   - bool: 是否成功获取到有效的用户ID
func sseAccountID(c *gin.Context) (uint, bool) {
	accountID, ok := c.Get("accountID")
	if !ok {
		return 0, false
	}
	userID, ok := accountID.(uint)
	return userID, ok && userID != 0
}

// SSERequireAuth SSE 连接认证中间件。
// 从查询参数或 Authorization 头中提取 Token，验证通过后将用户ID存入上下文。
//
// 返回值：
//   - gin.HandlerFunc: Gin 中间件处理函数
func (h *SSEHub) SSERequireAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		// 从查询参数获取 token
		token := c.Query("token")
		if token == "" {
			// 从 Authorization 头获取 token（支持 Bearer 格式）
			token = c.GetHeader("Authorization")
			if len(token) > 7 && token[:7] == "Bearer " {
				token = token[7:]
			}
		}
		// 没有 token，返回未授权
		if token == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing token"})
			return
		}
		// 解析并验证 token
		claims, err := auth.ParseToken(token)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
			return
		}
		// 将用户ID存入上下文
		c.Set("accountID", claims.AccountID)
		c.Next()
	}
}

// SSEHandler SSE 实时推送 HTTP 处理函数。
// 建立 SSE 长连接，向客户端实时推送通知消息，
// 并定期发送心跳包保持连接活跃。
//
// 参数：
//   - c: Gin 上下文
func (h *SSEHub) SSEHandler(c *gin.Context) {
	// 获取当前用户ID
	userID, ok := sseAccountID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid account"})
		return
	}

	// 设置 SSE 响应头
	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.WriteHeader(http.StatusOK)

	// 订阅通知推送
	ch := h.Subscribe(userID)
	// 函数退出时取消订阅
	defer h.Unsubscribe(userID, ch)

	ctx := c.Request.Context()
	// 获取 Flusher 用于立即刷新响应缓冲区
	flusher, _ := c.Writer.(http.Flusher)

	// 主循环：监听通知、连接断开和心跳
	for {
		select {
		case <-ctx.Done():
			// 客户端断开连接，退出
			return
		case n, ok := <-ch:
			if !ok {
				// 通道已关闭，退出
				return
			}
			// 将通知序列化为 JSON 并发送给客户端
			b, _ := json.Marshal(n)
			fmt.Fprintf(c.Writer, "data: %s\n\n", b)
			if flusher != nil {
				// 立即刷新缓冲区，确保消息实时到达
				flusher.Flush()
			}
		case <-time.After(30 * time.Second):
			// 30秒心跳包，保持连接活跃
			fmt.Fprintf(c.Writer, ": keepalive\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

// ListHandler 获取当前用户的通知列表 HTTP 处理函数。
// 返回最近的50条通知记录，按创建时间倒序排列。
//
// 参数：
//   - c: Gin 上下文
func (h *SSEHub) ListHandler(c *gin.Context) {
	// 获取当前用户ID
	userID, ok := sseAccountID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid account"})
		return
	}

	// 查询用户的通知列表（最多50条，按创建时间倒序）
	var notifications []Notification
	if err := h.db.WithContext(c.Request.Context()).
		Where("recipient_id = ?", userID).
		Order("created_at desc").
		Limit(50).
		Find(&notifications).Error; err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	// 确保返回空数组而不是 nil
	if notifications == nil {
		notifications = []Notification{}
	}
	c.JSON(200, gin.H{"notifications": notifications})
}

// MarkReadHandler 标记通知为已读 HTTP 处理函数。
// 支持标记单条通知为已读，或标记所有通知为已读（不传ID时）。
//
// 参数：
//   - c: Gin 上下文
func (h *SSEHub) MarkReadHandler(c *gin.Context) {
	// 获取当前用户ID
	userID, ok := sseAccountID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid account"})
		return
	}

	// 解析请求体
	var req struct {
		ID *uint `json:"id"`
	}
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	var err error
	if req.ID != nil {
		// 标记单条通知为已读（按通知ID和接收者ID）
		err = h.db.WithContext(c.Request.Context()).Model(&Notification{}).Where("id = ? AND recipient_id = ?", *req.ID, userID).Update("is_read", true).Error
	} else {
		// 标记所有通知为已读（按接收者ID）
		err = h.db.WithContext(c.Request.Context()).Model(&Notification{}).Where("recipient_id = ?", userID).Update("is_read", true).Error
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "ok"})
}

// UnreadCountHandler 获取未读通知数量 HTTP 处理函数。
// 返回当前用户的未读通知总数。
//
// 参数：
//   - c: Gin 上下文
func (h *SSEHub) UnreadCountHandler(c *gin.Context) {
	// 获取当前用户ID
	userID, ok := sseAccountID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid account"})
		return
	}

	// 统计未读通知数量
	var count int64
	if err := h.db.WithContext(c.Request.Context()).Model(&Notification{}).Where("recipient_id = ? AND is_read = ?", userID, false).Count(&count).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"count": count})
}

// RegisterRoutes 注册 SSE 相关的 HTTP 路由。
// 包括实时推送流、通知列表、标记已读、未读数量等接口。
//
// 参数：
//   - r:     Gin 引擎实例
//   - group: 路由分组（已应用认证中间件）
func (h *SSEHub) RegisterRoutes(r *gin.Engine, group *gin.RouterGroup) {
	group.GET("/stream", h.SSEHandler)
	group.POST("/list", h.ListHandler)
	group.POST("/markRead", h.MarkReadHandler)
	group.POST("/unreadCount", h.UnreadCountHandler)
}

// 编译期检查：确保 SSEHub 实现了 NotificationHub 接口
var _ NotificationHub = (*SSEHub)(nil)
