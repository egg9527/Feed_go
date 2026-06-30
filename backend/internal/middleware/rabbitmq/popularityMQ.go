package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// PopularityMQ 视频热度消息队列客户端
//
// 封装了视频热度更新事件的发布功能，负责管理独立的 RabbitMQ 通道，
// 用于发布视频热度变更事件到消息队列。
//
// 字段说明：
//   - ch: RabbitMQ 通道对象，用于消息发布
type PopularityMQ struct {
	ch *amqp.Channel
}

const (
	// popularityExchange 视频热度事件交换机名称
	popularityExchange   = "video.popularity.events"
	// popularityQueue 视频热度事件队列名称
	popularityQueue      = "video.popularity.events"
	// popularityBindingKey 视频热度队列绑定键，匹配所有热度相关路由
	popularityBindingKey = "video.popularity.*"

	// popularityUpdateRK 热度更新操作的路由键
	popularityUpdateRK = "video.popularity.update"
)

// PopularityEvent 视频热度事件消息体
//
// 用于在消息队列中传递视频热度变更事件的详细信息。
// 热度变化量可以为正数（增加热度）或负数（减少热度）。
//
// 字段说明：
//   - EventID: 事件唯一标识，用于幂等性检查和追踪
//   - VideoID: 视频 ID
//   - Change: 热度变化量，正数表示增加，负数表示减少
//   - OccurredAt: 事件发生时间（UTC）
type PopularityEvent struct {
	EventID    string    `json:"event_id"`
	VideoID    uint      `json:"video_id"`
	Change     int64     `json:"change"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewPopularityMQ 创建并初始化视频热度消息队列客户端
//
// 从基础 RabbitMQ 连接创建新的通道，并声明视频热度相关的交换机和队列。
// 如果初始化失败，会关闭已创建的通道并返回错误。
//
// 参数：
//   - base: 基础 RabbitMQ 连接实例
//
// 返回值：
//   - *PopularityMQ: 初始化成功的视频热度消息队列客户端
//   - error: 初始化失败时的错误信息
func NewPopularityMQ(base *RabbitMQ) (*PopularityMQ, error) {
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
	if err := DeclareTopic(ch, popularityExchange, popularityQueue, popularityBindingKey); err != nil {
		// 失败时关闭通道避免资源泄漏
		ch.Close()
		return nil, err
	}
	return &PopularityMQ{ch: ch}, nil
}

// Update 发布视频热度更新事件
//
// 当视频热度发生变化时，调用此方法发布热度更新事件到消息队列。
// change 参数可以为正数（增加热度）或负数（减少热度）。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - videoID: 视频 ID
//   - change: 热度变化量（正数增加，负数减少）
//
// 返回值：
//   - error: 发布失败时的错误信息
func (p *PopularityMQ) Update(ctx context.Context, videoID uint, change int64) error {
	// 检查客户端是否已初始化
	if p == nil || p.ch == nil {
		return errors.New("popularity mq is not initialized")
	}
	// 参数校验：视频 ID 和变化量不能为空
	if videoID == 0 || change == 0 {
		return errors.New("videoID and change are required")
	}
	// 生成唯一事件 ID
	id, err := newEventID(16)
	if err != nil {
		return err
	}
	// 构建事件消息体
	event := PopularityEvent{
		EventID:    id,
		VideoID:    videoID,
		Change:     change,
		OccurredAt: time.Now().UTC(),
	}
	// 以 JSON 格式发布消息
	return PublishJSON(ctx, p.ch, popularityExchange, popularityUpdateRK, event)
}
