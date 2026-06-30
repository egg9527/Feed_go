// Package message 提供私信（消息）相关的核心数据结构定义。
//
// 本包定义了私信消息实体、请求/响应结构体等数据模型，
// 是私信模块的数据基础，被 repository、service、handler 等层共同使用。
package message

import "time"

// Message 表示一条私信消息实体。
//
// 该结构体对应数据库中的 message 表，
// 记录了消息的发送者、接收者、内容、阅读状态和创建时间等信息。
type Message struct {
	// ID 消息的唯一标识（主键）
	ID uint `gorm:"primaryKey" json:"id"`
	// FromID 发送者用户ID
	FromID uint `gorm:"index:idx_message_from;not null" json:"from_id"`
	// ToID 接收者用户ID
	ToID uint `gorm:"index:idx_message_to;not null" json:"to_id"`
	// Content 消息内容
	Content string `gorm:"type:text;not null" json:"content"`
	// IsRead 是否已读标志
	IsRead bool `gorm:"default:false" json:"is_read"`
	// CreatedAt 消息创建时间
	CreatedAt time.Time `gorm:"autoCreateTime" json:"created_at"`
}

// SendRequest 表示发送私信的请求参数。
//
// 用于接收前端发起发送私信请求时的 JSON 入参，
// 需要传入接收者 ID 和消息内容。
type SendRequest struct {
	// ToID 接收者用户ID
	ToID uint `json:"to_id"`
	// Content 消息内容
	Content string `json:"content"`
}

// ListRequest 表示获取聊天消息列表的请求参数。
//
// 用于接收前端查询与某个用户的聊天记录时的 JSON 入参。
type ListRequest struct {
	// PeerID 对方用户ID（聊天对象）
	PeerID uint `json:"peer_id"`
}

// ListResponse 表示获取聊天消息列表的响应数据。
//
// 包含消息列表，用于返回给前端展示聊天记录。
type ListResponse struct {
	// Messages 消息列表
	Messages []Message `json:"messages"`
}
