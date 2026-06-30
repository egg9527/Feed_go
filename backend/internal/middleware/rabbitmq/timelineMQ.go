package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TimelineMQ 视频时间线消息队列客户端
//
// 封装了视频时间线更新事件的发布功能，负责管理独立的 RabbitMQ 通道，
// 用于发布新视频发布事件到消息队列，用于更新用户的关注时间线。
//
// 字段说明：
//   - ch: RabbitMQ 通道对象，用于消息发布
type TimelineMQ struct {
	ch *amqp.Channel
}

const (
	// timelineExchange 视频时间线事件交换机名称
	timelineExchange   = "video.timeline.events"
	// timelineQueue 视频时间线更新队列名称
	timelineQueue      = "video.timeline.update.queue"
	// timelineBindingKey 视频时间线队列绑定键，匹配所有时间线相关路由
	timelineBindingKey = "video.timeline.*"
	// timelinePublishRK 视频发布操作的路由键
	timelinePublishRK  = "video.timeline.publish"
)

// TimelineEvent 视频时间线事件消息体
//
// 用于在消息队列中传递视频发布事件的详细信息，
// 用于将新视频推送到粉丝的关注时间线中。
//
// 字段说明：
//   - EventID: 事件唯一标识，用于幂等性检查和追踪
//   - VideoID: 新发布的视频 ID
//   - CreateTime: 视频创建时间（毫秒时间戳）
//   - OccurredAt: 事件发生时间
type TimelineEvent struct {
	EventID    string    `json:"event_id"`
	VideoID    uint      `json:"video_id"`
	CreateTime int64     `json:"create_time"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewTimelineMQ 创建并初始化视频时间线消息队列客户端
//
// 从基础 RabbitMQ 连接创建新的通道，并声明视频时间线相关的交换机和队列。
// 如果初始化失败，会关闭已创建的通道并返回错误。
//
// 参数：
//   - base: 基础 RabbitMQ 连接实例
//
// 返回值：
//   - *TimelineMQ: 初始化成功的视频时间线消息队列客户端
//   - error: 初始化失败时的错误信息
func NewTimelineMQ(base *RabbitMQ) (*TimelineMQ, error) {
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
	if err := DeclareTopic(ch, timelineExchange, timelineQueue, timelineBindingKey); err != nil {
		// 失败时关闭通道避免资源泄漏
		ch.Close()
		return nil, err
	}
	return &TimelineMQ{ch: ch}, nil
}

// PublishVideo 发布视频时间线更新事件
//
// 当博主发布新视频时，调用此方法发布视频发布事件到消息队列，
// 用于异步更新所有粉丝的关注时间线。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - videoID: 新发布的视频 ID
//   - createTime: 视频创建时间
//
// 返回值：
//   - error: 发布失败时的错误信息
func (t *TimelineMQ) PublishVideo(ctx context.Context, videoID uint, createTime time.Time) error {
	// 检查客户端是否已初始化
	if t == nil || t.ch == nil {
		return errors.New("timeline mq is not initialized")
	}
	// 参数校验：视频 ID 不能为空
	if videoID == 0 {
		return errors.New("videoID are required")
	}
	// 生成唯一事件 ID
	id, err := newEventID(16)
	if err != nil {
		return err
	}
	// 构建事件消息体
	timeline := TimelineEvent{
		EventID:    id,
		VideoID:    videoID,
		CreateTime: createTime.UnixMilli(),
		OccurredAt: time.Now(),
	}
	// 以 JSON 格式发布消息
	return PublishJSON(ctx, t.ch, timelineExchange, timelinePublishRK, timeline)
}
