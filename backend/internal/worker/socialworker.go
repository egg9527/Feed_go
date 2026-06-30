// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	"feedsystem_video_go/internal/social"
	"log"
	"time"

	"github.com/go-sql-driver/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
)

// SocialWorker 关注事件工作者，负责消费社交关系（关注/取关）事件队列，
// 并将关注关系持久化到数据库中。
//
// 字段说明：
//   - ch:    RabbitMQ 通道，用于消费消息
//   - repo:  社交关系仓储，用于操作关注关系数据
//   - queue: 消费的队列名称
type SocialWorker struct {
	ch    *amqp.Channel
	repo  *social.SocialRepository
	queue string
}

// NewSocialWorker 创建并返回一个新的 SocialWorker 实例。
//
// 参数：
//   - ch:    RabbitMQ 通道
//   - repo:  社交关系仓储
//   - queue: 队列名称
//
// 返回值：
//   - *SocialWorker: 初始化后的关注事件工作者
func NewSocialWorker(ch *amqp.Channel, repo *social.SocialRepository, queue string) *SocialWorker {
	return &SocialWorker{ch: ch, repo: repo, queue: queue}
}

// Run 启动关注事件工作者，开始消费队列中的消息。
// 该方法会阻塞当前 goroutine，直到 ctx 被取消或消费通道关闭。
//
// 参数：
//   - ctx: 上下文，用于控制工作者的生命周期
//
// 返回值：
//   - error: 启动失败或运行过程中的错误
func (w *SocialWorker) Run(ctx context.Context) error {
	// 检查工作者是否已正确初始化
	if w == nil || w.ch == nil || w.repo == nil {
		return errors.New("social worker is not initialized")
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
func (w *SocialWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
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
				log.Printf("social worker: 重试 %d 次后仍失败, 丢弃: %v", maxRetries, err)
				_ = d.Ack(false)
				return
			}
			// 指数退避：1s, 2s, 4s
			wait := time.Duration(1<<uint(i)) * time.Second
			log.Printf("social worker: 处理失败, %v 后重试 (%d/%d): %v", wait, i+1, maxRetries, err)
			time.Sleep(wait)
			continue
		}
		// 处理成功，确认消息
		_ = d.Ack(false)
		return
	}
}

// process 解析并处理关注事件消息体。
// 根据事件类型（follow/unfollow）执行相应的关注或取关操作。
//
// 参数：
//   - ctx:  上下文
//   - body: 消息体的原始字节
//
// 返回值：
//   - error: 处理失败时返回错误
func (w *SocialWorker) process(ctx context.Context, body []byte) error {
	// 解析 JSON 消息为社交事件对象
	var evt rabbitmq.SocialEvent
	if err := json.Unmarshal(body, &evt); err != nil {
		// 解析事件失败，直接丢弃
		return nil
	}
	// 参数校验：关注者ID和被关注者ID均不能为0
	if evt.FollowerID == 0 || evt.VloggerID == 0 {
		return nil
	}

	// 根据事件动作类型分发处理
	switch evt.Action {
	case "follow":
		// 执行关注操作
		err := w.repo.Follow(ctx, &social.Social{
			FollowerID: evt.FollowerID,
			VloggerID:  evt.VloggerID,
		})
		if err == nil {
			return nil
		}
		// 检查是否为 MySQL 唯一索引冲突（重复关注）
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			// 重复关注视为成功
			return nil
		}
		return err
	case "unfollow":
		// 执行取关操作
		return w.repo.Unfollow(ctx, &social.Social{
			FollowerID: evt.FollowerID,
			VloggerID:  evt.VloggerID,
		})
	default:
		// 未知事件类型，直接丢弃
		return nil
	}
}
