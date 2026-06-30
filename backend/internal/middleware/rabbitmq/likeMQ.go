package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// LikeMQ 点赞消息队列客户端
//
// 封装了点赞相关事件的发布功能，负责管理独立的 RabbitMQ 通道，
// 用于发布点赞和取消点赞事件到消息队列。
//
// 字段说明：
//   - ch: RabbitMQ 通道对象，用于消息发布
type LikeMQ struct {
	ch *amqp.Channel
}

const (
	// likeExchange 点赞事件交换机名称
	likeExchange   = "like.events"
	// likeQueue 点赞事件队列名称
	likeQueue      = "like.events"
	// likeBindingKey 点赞队列绑定键，匹配所有点赞相关路由
	likeBindingKey = "like.*"

	// likeLikeRK 点赞操作的路由键
	likeLikeRK   = "like.like"
	// likeUnlikeRK 取消点赞操作的路由键
	likeUnlikeRK = "like.unlike"
)

// LikeEvent 点赞事件消息体
//
// 用于在消息队列中传递点赞或取消点赞事件的详细信息。
//
// 字段说明：
//   - EventID: 事件唯一标识，用于幂等性检查和追踪
//   - Action: 事件动作类型，如 "like"（点赞）或 "unlike"（取消点赞）
//   - UserID: 执行点赞操作的用户 ID
//   - VideoID: 被点赞的视频 ID
//   - OccurredAt: 事件发生时间
type LikeEvent struct {
	EventID    string    `json:"event_id"`
	Action     string    `json:"action"`
	UserID     uint      `json:"user_id"`
	VideoID    uint      `json:"video_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewLikeMQ 创建并初始化点赞消息队列客户端
//
// 从基础 RabbitMQ 连接创建新的通道，并声明点赞相关的交换机和队列。
// 如果初始化失败，会关闭已创建的通道并返回错误。
//
// 参数：
//   - base: 基础 RabbitMQ 连接实例
//
// 返回值：
//   - *LikeMQ: 初始化成功的点赞消息队列客户端
//   - error: 初始化失败时的错误信息
func NewLikeMQ(base *RabbitMQ) (*LikeMQ, error) {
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
	if err := DeclareTopic(ch, likeExchange, likeQueue, likeBindingKey); err != nil {
		// 失败时关闭通道避免资源泄漏
		ch.Close()
		return nil, err
	}
	return &LikeMQ{ch: ch}, nil
}

// Like 发布点赞事件
//
// 当用户对视频点赞时，调用此方法发布点赞事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - userID: 点赞用户 ID
//   - videoID: 被点赞的视频 ID
//
// 返回值：
//   - error: 发布失败时的错误信息
func (l *LikeMQ) Like(ctx context.Context, userID, videoID uint) error {
	return l.publish(ctx, "like", likeLikeRK, userID, videoID)
}

// Unlike 发布取消点赞事件
//
// 当用户取消对视频的点赞时，调用此方法发布取消点赞事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - userID: 取消点赞的用户 ID
//   - videoID: 被取消点赞的视频 ID
//
// 返回值：
//   - error: 发布失败时的错误信息
func (l *LikeMQ) Unlike(ctx context.Context, userID, videoID uint) error {
	return l.publish(ctx, "unlike", likeUnlikeRK, userID, videoID)
}

// publish 内部方法：发布点赞事件到消息队列
//
// 构建点赞事件消息体，生成唯一事件 ID，然后以 JSON 格式发布到交换机。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - action: 事件动作类型（like/unlike）
//   - routingKey: 路由键
//   - userID: 用户 ID
//   - videoID: 视频 ID
//
// 返回值：
//   - error: 发布失败时的错误信息
func (l *LikeMQ) publish(ctx context.Context, action, routingKey string, userID, videoID uint) error {
	// 检查客户端是否已初始化
	if l == nil || l.ch == nil {
		return errors.New("like mq is not initialized")
	}
	// 参数校验：用户 ID 和视频 ID 不能为空
	if userID == 0 || videoID == 0 {
		return errors.New("userID and videoID are required")
	}
	// 生成唯一事件 ID
	id, err := newEventID(16)
	if err != nil {
		return err
	}
	// 构建事件消息体
	event := LikeEvent{
		EventID:    id,
		Action:     action,
		UserID:     userID,
		VideoID:    videoID,
		OccurredAt: time.Now(),
	}
	// 以 JSON 格式发布消息
	return PublishJSON(ctx, l.ch, likeExchange, routingKey, event)
}
