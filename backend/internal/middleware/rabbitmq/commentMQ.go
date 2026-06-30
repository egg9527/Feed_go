package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// CommentMQ 评论消息队列客户端
//
// 封装了评论相关事件的发布功能，负责管理独立的 RabbitMQ 通道，
// 用于发布评论发布和评论删除事件到消息队列。
//
// 字段说明：
//   - ch: RabbitMQ 通道对象，用于消息发布
type CommentMQ struct {
	ch *amqp.Channel
}

const (
	// commentExchange 评论事件交换机名称
	commentExchange   = "comment.events"
	// commentQueue 评论事件队列名称
	commentQueue      = "comment.events"
	// commentBindingKey 评论队列绑定键，匹配所有评论相关路由
	commentBindingKey = "comment.*"

	// commentPublishRK 发布评论操作的路由键
	commentPublishRK = "comment.publish"
	// commentDeleteRK 删除评论操作的路由键
	commentDeleteRK  = "comment.delete"
)

// CommentEvent 评论事件消息体
//
// 用于在消息队列中传递评论发布或删除事件的详细信息。
// 发布评论时会包含评论内容、用户信息等完整字段；
// 删除评论时通常只需要评论 ID。
//
// 字段说明：
//   - EventID: 事件唯一标识，用于幂等性检查和追踪
//   - Action: 事件动作类型，如 "publish"（发布）或 "delete"（删除）
//   - CommentID: 评论 ID（删除评论时使用）
//   - Username: 发表评论的用户名
//   - VideoID: 评论所属的视频 ID
//   - AuthorID: 评论作者 ID
//   - Content: 评论内容
//   - OccurredAt: 事件发生时间（UTC）
type CommentEvent struct {
	EventID    string    `json:"event_id"`
	Action     string    `json:"action"`
	CommentID  uint      `json:"comment_id,omitempty"`
	Username   string    `json:"username,omitempty"`
	VideoID    uint      `json:"video_id,omitempty"`
	AuthorID   uint      `json:"author_id,omitempty"`
	Content    string    `json:"content,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewCommentMQ 创建并初始化评论消息队列客户端
//
// 从基础 RabbitMQ 连接创建新的通道，并声明评论相关的交换机和队列。
// 如果初始化失败，会关闭已创建的通道并返回错误。
//
// 参数：
//   - base: 基础 RabbitMQ 连接实例
//
// 返回值：
//   - *CommentMQ: 初始化成功的评论消息队列客户端
//   - error: 初始化失败时的错误信息
func NewCommentMQ(base *RabbitMQ) (*CommentMQ, error) {
	// 检查基础连接是否为空
	if base == nil {
		return nil, errors.New("rabbitmq base is nil")
	}
	// 创建新的通道
	ch, err := base.NewChannel()
	if err != nil {
		return nil, err
	}
	// 声明 Topic 交换机和队列
	if err := DeclareTopic(ch, commentExchange, commentQueue, commentBindingKey); err != nil {
		// 失败时关闭通道避免资源泄漏
		ch.Close()
		return nil, err
	}
	return &CommentMQ{ch: ch}, nil
}

// Publish 发布评论发布事件
//
// 当用户发布新评论时，调用此方法发布评论事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - username: 发表评论的用户名
//   - videoID: 评论所属的视频 ID
//   - authorID: 评论作者 ID
//   - content: 评论内容
//
// 返回值：
//   - error: 发布失败时的错误信息
func (c *CommentMQ) Publish(ctx context.Context, username string, videoID, authorID uint, content string) error {
	return c.publish(ctx, "publish", commentPublishRK, CommentEvent{
		Username: username,
		VideoID:  videoID,
		AuthorID: authorID,
		Content:  content,
	})
}

// Delete 发布评论删除事件
//
// 当评论被删除时，调用此方法发布删除事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - commentID: 被删除的评论 ID
//
// 返回值：
//   - error: 发布失败时的错误信息
func (c *CommentMQ) Delete(ctx context.Context, commentID uint) error {
	return c.publish(ctx, "delete", commentDeleteRK, CommentEvent{
		CommentID: commentID,
	})
}

// publish 内部方法：发布评论事件到消息队列
//
// 构建评论事件消息体，生成唯一事件 ID，设置事件发生时间（UTC），
// 然后以 JSON 格式发布到交换机。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - action: 事件动作类型（publish/delete）
//   - routingKey: 路由键
//   - evt: 评论事件部分数据（不含 EventID、Action、OccurredAt）
//
// 返回值：
//   - error: 发布失败时的错误信息
func (c *CommentMQ) publish(ctx context.Context, action, routingKey string, evt CommentEvent) error {
	// 检查客户端是否已初始化
	if c == nil || c.ch == nil {
		return errors.New("comment mq is not initialized")
	}
	// 生成唯一事件 ID
	id, err := newEventID(16)
	if err != nil {
		return err
	}
	// 补充事件的公共字段
	evt.EventID = id
	evt.Action = action
	evt.OccurredAt = time.Now().UTC()
	// 以 JSON 格式发布消息
	return PublishJSON(ctx, c.ch, commentExchange, routingKey, evt)
}
