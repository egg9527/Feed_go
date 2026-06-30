// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	"feedsystem_video_go/internal/video"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// LikeWorker 点赞事件工作者，负责消费点赞/取消点赞事件队列，
// 更新点赞记录、视频点赞计数和视频热度值。
//
// 字段说明：
//   - ch:     RabbitMQ 通道，用于消费消息
//   - likes:  点赞数据仓储，用于操作用户点赞记录
//   - videos: 视频数据仓储，用于操作视频统计数据
//   - queue:  消费的队列名称
type LikeWorker struct {
	ch     *amqp.Channel
	likes  *video.LikeRepository
	videos *video.VideoRepository
	queue  string
}

// NewLikeWorker 创建并返回一个新的 LikeWorker 实例。
//
// 参数：
//   - ch:     RabbitMQ 通道
//   - likes:  点赞数据仓储
//   - videos: 视频数据仓储
//   - queue:  队列名称
//
// 返回值：
//   - *LikeWorker: 初始化后的点赞事件工作者
func NewLikeWorker(ch *amqp.Channel, likes *video.LikeRepository, videos *video.VideoRepository, queue string) *LikeWorker {
	return &LikeWorker{ch: ch, likes: likes, videos: videos, queue: queue}
}

// Run 启动点赞事件工作者，开始消费队列中的消息。
// 该方法会阻塞当前 goroutine，直到 ctx 被取消或消费通道关闭。
//
// 参数：
//   - ctx: 上下文，用于控制工作者的生命周期
//
// 返回值：
//   - error: 启动失败或运行过程中的错误
func (w *LikeWorker) Run(ctx context.Context) error {
	// 检查工作者是否已正确初始化
	if w == nil || w.ch == nil || w.likes == nil || w.videos == nil {
		return errors.New("like worker is not initialized")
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
func (w *LikeWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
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
				log.Printf("like worker: 重试 %d 次后仍失败, 丢弃: %v", maxRetries, err)
				_ = d.Ack(false)
				return
			}
			// 指数退避：1s, 2s, 4s
			wait := time.Duration(1<<uint(i)) * time.Second
			log.Printf("like worker: 处理失败, %v 后重试 (%d/%d): %v", wait, i+1, maxRetries, err)
			time.Sleep(wait)
			continue
		}
		// 处理成功，确认消息
		_ = d.Ack(false)
		return
	}
}

// process 解析并处理点赞事件消息体。
// 根据事件类型（like/unlike）执行相应的点赞或取消点赞操作。
//
// 参数：
//   - ctx:  上下文
//   - body: 消息体的原始字节
//
// 返回值：
//   - error: 处理失败时返回错误
func (w *LikeWorker) process(ctx context.Context, body []byte) error {
	// 解析 JSON 消息为点赞事件对象
	var evt rabbitmq.LikeEvent
	if err := json.Unmarshal(body, &evt); err != nil {
		// 解析事件失败，直接丢弃
		return nil
	}
	// 参数校验：用户ID和视频ID均不能为0
	if evt.UserID == 0 || evt.VideoID == 0 {
		return nil
	}

	// 根据事件动作类型分发处理
	switch evt.Action {
	case "like":
		// 执行点赞操作
		return w.applyLike(ctx, evt.UserID, evt.VideoID)
	case "unlike":
		// 执行取消点赞操作
		return w.applyUnlike(ctx, evt.UserID, evt.VideoID)
	default:
		// 未知事件类型，直接丢弃
		return nil
	}
}

// applyLike 执行点赞操作。
// 校验视频存在后，创建点赞记录，并更新视频的点赞计数和热度值。
//
// 参数：
//   - ctx:     上下文
//   - userID:  点赞用户ID
//   - videoID: 视频ID
//
// 返回值：
//   - error: 操作失败时返回错误
func (w *LikeWorker) applyLike(ctx context.Context, userID, videoID uint) error {
	// 校验视频是否存在
	ok, err := w.videos.IsExist(ctx, videoID)
	if err != nil {
		return err
	}
	if !ok {
		// 视频不存在，直接返回
		return nil
	}

	// 创建点赞记录（忽略重复点赞）
	created, err := w.likes.LikeIgnoreDuplicate(ctx, &video.Like{
		VideoID:   videoID,
		AccountID: userID,
		CreatedAt: time.Now(),
	})
	if err != nil {
		return err
	}
	if !created {
		// 重复点赞，无需更新计数
		return nil
	}

	// 视频点赞数 +1
	if err := w.videos.ChangeLikesCount(ctx, videoID, 1); err != nil {
		return err
	}
	// 视频热度值 +1
	return w.videos.ChangePopularity(ctx, videoID, 1)
}

// applyUnlike 执行取消点赞操作。
// 校验视频存在后，删除点赞记录，并更新视频的点赞计数和热度值。
//
// 参数：
//   - ctx:     上下文
//   - userID:  取消点赞的用户ID
//   - videoID: 视频ID
//
// 返回值：
//   - error: 操作失败时返回错误
func (w *LikeWorker) applyUnlike(ctx context.Context, userID, videoID uint) error {
	// 校验视频是否存在
	ok, err := w.videos.IsExist(ctx, videoID)
	if err != nil {
		return err
	}
	if !ok {
		// 视频不存在，直接返回
		return nil
	}

	// 删除点赞记录
	deleted, err := w.likes.DeleteByVideoAndAccount(ctx, videoID, userID)
	if err != nil {
		return err
	}
	if !deleted {
		// 未找到点赞记录，无需更新计数
		return nil
	}

	// 视频点赞数 -1
	if err := w.videos.ChangeLikesCount(ctx, videoID, -1); err != nil {
		return err
	}
	// 视频热度值 -1
	return w.videos.ChangePopularity(ctx, videoID, -1)
}
