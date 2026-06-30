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
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// CommentWorker 评论事件工作者，负责消费评论发布/删除事件队列，
// 更新评论记录并调整视频热度值。
//
// 字段说明：
//   - ch:       RabbitMQ 通道，用于消费消息
//   - comments: 评论数据仓储，用于操作评论数据
//   - videos:   视频数据仓储，用于操作视频统计数据
//   - queue:    消费的队列名称
type CommentWorker struct {
	ch       *amqp.Channel
	comments *video.CommentRepository
	videos   *video.VideoRepository
	queue    string
}

// NewCommentWorker 创建并返回一个新的 CommentWorker 实例。
//
// 参数：
//   - ch:       RabbitMQ 通道
//   - comments: 评论数据仓储
//   - videos:   视频数据仓储
//   - queue:    队列名称
//
// 返回值：
//   - *CommentWorker: 初始化后的评论事件工作者
func NewCommentWorker(ch *amqp.Channel, comments *video.CommentRepository, videos *video.VideoRepository, queue string) *CommentWorker {
	return &CommentWorker{ch: ch, comments: comments, videos: videos, queue: queue}
}

// Run 启动评论事件工作者，开始消费队列中的消息。
// 该方法会阻塞当前 goroutine，直到 ctx 被取消或消费通道关闭。
//
// 参数：
//   - ctx: 上下文，用于控制工作者的生命周期
//
// 返回值：
//   - error: 启动失败或运行过程中的错误
func (w *CommentWorker) Run(ctx context.Context) error {
	// 检查工作者是否已正确初始化
	if w == nil || w.ch == nil || w.comments == nil || w.videos == nil {
		return errors.New("comment worker is not initialized")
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
func (w *CommentWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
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
				log.Printf("comment worker: 重试 %d 次后仍失败, 丢弃: %v", maxRetries, err)
				_ = d.Ack(false)
				return
			}
			// 指数退避：1s, 2s, 4s
			wait := time.Duration(1<<uint(i)) * time.Second
			log.Printf("comment worker: 处理失败, %v 后重试 (%d/%d): %v", wait, i+1, maxRetries, err)
			time.Sleep(wait)
			continue
		}
		// 处理成功，确认消息
		_ = d.Ack(false)
		return
	}
}

// process 解析并处理评论事件消息体。
// 根据事件类型（publish/delete）执行相应的评论发布或删除操作。
//
// 参数：
//   - ctx:  上下文
//   - body: 消息体的原始字节
//
// 返回值：
//   - error: 处理失败时返回错误
func (w *CommentWorker) process(ctx context.Context, body []byte) error {
	// 解析 JSON 消息为评论事件对象
	var evt rabbitmq.CommentEvent
	if err := json.Unmarshal(body, &evt); err != nil {
		// 解析事件失败，直接丢弃
		return nil
	}
	// 根据事件动作类型分发处理
	switch evt.Action {
	case "publish":
		// 执行评论发布操作
		return w.applyPublish(ctx, &evt)
	case "delete":
		// 执行评论删除操作
		return w.applyDelete(ctx, &evt)
	default:
		// 未知事件类型，直接丢弃
		return nil
	}
}

// applyPublish 执行评论发布操作。
// 校验参数和视频存在后，创建评论记录，并更新视频热度值。
//
// 参数：
//   - ctx: 上下文
//   - evt: 评论事件对象，包含评论相关信息
//
// 返回值：
//   - error: 操作失败时返回错误
func (w *CommentWorker) applyPublish(ctx context.Context, evt *rabbitmq.CommentEvent) error {
	// 参数校验：事件对象、视频ID、作者ID不能为空，评论内容不能为空
	if evt == nil || evt.VideoID == 0 || evt.AuthorID == 0 || strings.TrimSpace(evt.Content) == "" {
		return nil
	}

	// 校验视频是否存在
	ok, err := w.videos.IsExist(ctx, evt.VideoID)
	if err != nil {
		return err
	}
	if !ok {
		// 视频不存在，直接返回
		return nil
	}

	// 构造评论对象并创建
	c := &video.Comment{
		Username: strings.TrimSpace(evt.Username),
		VideoID:  evt.VideoID,
		AuthorID: evt.AuthorID,
		Content:  strings.TrimSpace(evt.Content),
	}
	if err := w.comments.CreateComment(ctx, c); err != nil {
		return err
	}
	// 视频热度值 +1
	return w.videos.ChangePopularity(ctx, evt.VideoID, 1)
}

// applyDelete 执行评论删除操作。
// 根据评论ID查找并删除对应的评论记录。
//
// 参数：
//   - ctx: 上下文
//   - evt: 评论事件对象，包含评论ID
//
// 返回值：
//   - error: 操作失败时返回错误
func (w *CommentWorker) applyDelete(ctx context.Context, evt *rabbitmq.CommentEvent) error {
	// 参数校验：事件对象和评论ID不能为空
	if evt == nil || evt.CommentID == 0 {
		return nil
	}
	// 根据评论ID查找评论
	c, err := w.comments.GetByID(ctx, evt.CommentID)
	if err != nil {
		return err
	}
	if c == nil {
		// 评论不存在，直接返回
		return nil
	}
	// 删除评论
	return w.comments.DeleteComment(ctx, c)
}
