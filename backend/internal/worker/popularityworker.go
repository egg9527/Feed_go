// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// PopularityWorker 热度更新工作者，负责消费热度变更事件队列，
// 将视频热度的增量变更同步更新到 Redis 缓存中。
//
// 字段说明：
//   - ch:    RabbitMQ 通道，用于消费消息
//   - cache: Redis 缓存客户端，用于更新视频热度缓存
//   - queue: 消费的队列名称
type PopularityWorker struct {
	ch    *amqp.Channel
	cache *rediscache.Client
	queue string
}

// NewPopularityWorker 创建并返回一个新的 PopularityWorker 实例。
//
// 参数：
//   - ch:    RabbitMQ 通道
//   - cache: Redis 缓存客户端
//   - queue: 队列名称
//
// 返回值：
//   - *PopularityWorker: 初始化后的热度更新工作者
func NewPopularityWorker(ch *amqp.Channel, cache *rediscache.Client, queue string) *PopularityWorker {
	return &PopularityWorker{ch: ch, cache: cache, queue: queue}
}

// Run 启动热度更新工作者，开始消费队列中的消息。
// 该方法会阻塞当前 goroutine，直到 ctx 被取消或消费通道关闭。
//
// 参数：
//   - ctx: 上下文，用于控制工作者的生命周期
//
// 返回值：
//   - error: 启动失败或运行过程中的错误
func (w *PopularityWorker) Run(ctx context.Context) error {
	// 检查工作者是否已正确初始化
	if w == nil || w.ch == nil || w.cache == nil {
		return errors.New("popularity worker is not initialized")
	}
	if w.queue == "" {
		return errors.New("queue is required")
	}

	// 注册消费者，开始从队列获取消息
	deliveries, err := w.ch.Consume(
		w.queue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	// 主循环：持续监听上下文取消和消息投递
	for {
		select {
		case <-ctx.Done():
			// 上下文已取消，退出工作者
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				// 消费通道已关闭，退出
				return errors.New("deliveries channel closed")
			}
			// 处理单条消息
			w.handleDelivery(ctx, d)
		}
	}
}

// handleDelivery 处理单条消息投递，包含重试机制。
// 最多重试 maxRetries 次，每次重试采用指数退避策略。
//
// 参数：
//   - ctx: 上下文
//   - d:   RabbitMQ 消息投递对象
func (w *PopularityWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
	const maxRetries = 3
	// 循环重试，最多 maxRetries+1 次尝试（首次 + 3次重试）
	for i := 0; i <= maxRetries; i++ {
		select {
		case <-ctx.Done():
			// 上下文取消，否定应答并重新入队
			_ = d.Nack(false, true)
			return
		default:
		}
		// 处理消息体
		if err := w.process(ctx, d.Body); err != nil {
			// 已达最大重试次数，记录日志并丢弃消息
			if i >= maxRetries {
				log.Printf("popularity worker: 重试 %d 次后仍失败, 丢弃: %v", maxRetries, err)
				_ = d.Ack(false)
				return
			}
			// 指数退避：1s, 2s, 4s
			wait := time.Duration(1<<uint(i)) * time.Second
			log.Printf("popularity worker: 处理失败, %v 后重试 (%d/%d): %v", wait, i+1, maxRetries, err)
			time.Sleep(wait)
			continue
		}
		// 处理成功，确认消息
		_ = d.Ack(false)
		return
	}
}

// process 解析并处理热度更新事件消息体。
// 从消息中提取视频ID和热度增量，更新 Redis 中的视频热度缓存。
//
// 参数：
//   - ctx:  上下文
//   - body: 消息体的原始字节
//
// 返回值：
//   - error: 处理失败时返回错误
func (w *PopularityWorker) process(ctx context.Context, body []byte) error {
	// 解析 JSON 消息为热度事件对象
	var evt rabbitmq.PopularityEvent
	if err := json.Unmarshal(body, &evt); err != nil {
		// 解析事件失败，直接丢弃
		return nil
	}
	// 参数校验：视频ID和热度变化量均不能为0
	if evt.VideoID == 0 || evt.Change == 0 {
		return nil
	}
	// 更新 Redis 缓存中的视频热度值
	video.UpdatePopularityCache(ctx, w.cache, evt.VideoID, evt.Change)
	return nil
}
