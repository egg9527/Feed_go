package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// SocialMQ 社交关系消息队列客户端
//
// 封装了社交关系相关事件的发布功能，负责管理独立的 RabbitMQ 通道，
// 用于发布关注和取消关注事件到消息队列。
//
// 字段说明：
//   - ch: RabbitMQ 通道对象，用于消息发布
type SocialMQ struct {
	ch *amqp.Channel
}

const (
	// socialExchange 社交事件交换机名称
	socialExchange   = "social.events"
	// socialQueue 社交事件队列名称
	socialQueue      = "social.events"
	// socialBindingKey 社交队列绑定键，匹配所有社交相关路由
	socialBindingKey = "social.*"

	// socialFollowRK 关注操作的路由键
	socialFollowRK   = "social.follow"
	// socialUnfollowRK 取消关注操作的路由键
	socialUnfollowRK = "social.unfollow"
)

// SocialEvent 社交事件消息体
//
// 用于在消息队列中传递关注或取消关注事件的详细信息。
//
// 字段说明：
//   - EventID: 事件唯一标识，用于幂等性检查和追踪
//   - Action: 事件动作类型，如 "follow"（关注）或 "unfollow"（取消关注）
//   - FollowerID: 粉丝用户 ID（发起关注的用户）
//   - VloggerID: 视频博主 ID（被关注的用户）
//   - OccurredAt: 事件发生时间（UTC）
type SocialEvent struct {
	EventID    string    `json:"event_id"`
	Action     string    `json:"action"`
	FollowerID uint      `json:"follower_id"`
	VloggerID  uint      `json:"vlogger_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewSocialMQ 创建并初始化社交关系消息队列客户端
//
// 从基础 RabbitMQ 连接创建新的通道，并声明社交关系相关的交换机和队列。
// 如果初始化失败，会关闭已创建的通道并返回错误。
//
// 参数：
//   - base: 基础 RabbitMQ 连接实例
//
// 返回值：
//   - *SocialMQ: 初始化成功的社交关系消息队列客户端
//   - error: 初始化失败时的错误信息
func NewSocialMQ(base *RabbitMQ) (*SocialMQ, error) {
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
	if err := DeclareTopic(ch, socialExchange, socialQueue, socialBindingKey); err != nil {
		// 失败时关闭通道避免资源泄漏
		ch.Close()
		return nil, err
	}
	return &SocialMQ{ch: ch}, nil
}

// Follow 发布关注事件
//
// 当用户关注另一个用户时，调用此方法发布关注事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - followerID: 粉丝用户 ID（发起关注的用户）
//   - vloggerID: 视频博主 ID（被关注的用户）
//
// 返回值：
//   - error: 发布失败时的错误信息
func (s *SocialMQ) Follow(ctx context.Context, followerID, vloggerID uint) error {
	return s.publish(ctx, "follow", socialFollowRK, followerID, vloggerID)
}

// UnFollow 发布取消关注事件
//
// 当用户取消关注另一个用户时，调用此方法发布取消关注事件到消息队列。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - followerID: 粉丝用户 ID（发起取消关注的用户）
//   - vloggerID: 视频博主 ID（被取消关注的用户）
//
// 返回值：
//   - error: 发布失败时的错误信息
func (s *SocialMQ) UnFollow(ctx context.Context, followerID, vloggerID uint) error {
	return s.publish(ctx, "unfollow", socialUnfollowRK, followerID, vloggerID)
}

// publish 内部方法：发布社交事件到消息队列
//
// 构建社交事件消息体，生成唯一事件 ID，设置事件发生时间（UTC），
// 然后以 JSON 格式发布到交换机。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - action: 事件动作类型（follow/unfollow）
//   - routingKey: 路由键
//   - followerID: 粉丝用户 ID
//   - vloggerID: 视频博主 ID
//
// 返回值：
//   - error: 发布失败时的错误信息
func (s *SocialMQ) publish(ctx context.Context, action, routingKey string, followerID, vloggerID uint) error {
	// 检查客户端是否已初始化
	if s == nil || s.ch == nil {
		return errors.New("social mq is not initialized")
	}
	// 参数校验：粉丝 ID 和博主 ID 不能为空
	if followerID == 0 || vloggerID == 0 {
		return errors.New("followerID and vloggerID are required")
	}
	// 生成唯一事件 ID
	id, err := newEventID(16)
	if err != nil {
		return err
	}
	// 构建事件消息体
	evt := SocialEvent{
		EventID:    id,
		Action:     action,
		FollowerID: followerID,
		VloggerID:  vloggerID,
		OccurredAt: time.Now().UTC(),
	}
	// 以 JSON 格式发布消息
	return PublishJSON(ctx, s.ch, socialExchange, routingKey, evt)
}
