// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/gorm"
)

// Notification 通知消息数据模型，表示一条用户通知记录。
//
// 字段说明：
//   - ID:          通知记录唯一标识（主键）
//   - RecipientID: 接收者用户ID（被通知的用户）
//   - SenderID:    发送者用户ID（触发通知的用户）
//   - Type:        通知类型（如 like/comment/follow）
//   - TargetID:    目标ID（如视频ID、用户ID等）
//   - Content:     通知内容描述
//   - IsRead:      是否已读标记
//   - CreatedAt:   通知创建时间
type Notification struct {
	ID          uint      `gorm:"primaryKey" json:"id"`
	RecipientID uint      `gorm:"index;not null" json:"recipient_id"`
	SenderID    uint      `gorm:"not null" json:"sender_id"`
	Type        string    `gorm:"type:varchar(50);not null" json:"type"`
	TargetID    uint      `json:"target_id"`
	Content     string    `gorm:"type:varchar(255)" json:"content"`
	IsRead      bool      `gorm:"default:false" json:"is_read"`
	CreatedAt   time.Time `gorm:"autoCreateTime" json:"created_at"`
}

// NotificationWorker 通知推送工作者，负责消费各类业务事件，
// 生成对应的通知记录存入数据库，并通过 NotificationHub 实时推送给在线用户。
//
// 字段说明：
//   - ch:    RabbitMQ 通道，用于消费消息
//   - db:    数据库连接实例，用于存储通知记录
//   - queue: 消费的队列名称
//   - hub:   通知推送 Hub 接口，用于实时推送通知
type NotificationWorker struct {
	ch    *amqp.Channel
	db    *gorm.DB
	queue string
	hub   NotificationHub
}

// NotificationHub 通知推送 Hub 接口，定义了向指定用户推送通知的能力。
// 实现该接口的类型可以将通知实时推送给在线用户（如 SSE Hub）。
type NotificationHub interface {
	// Push 向指定用户推送一条通知
	// 参数：
	//   - userID: 接收通知的用户ID
	//   - n:      通知对象
	Push(userID uint, n *Notification)
}

// NewNotificationWorker 创建并返回一个新的 NotificationWorker 实例。
//
// 参数：
//   - ch:    RabbitMQ 通道
//   - db:    数据库连接实例
//   - queue: 队列名称
//   - hub:   通知推送 Hub 接口（可为 nil）
//
// 返回值：
//   - *NotificationWorker: 初始化后的通知推送工作者
func NewNotificationWorker(ch *amqp.Channel, db *gorm.DB, queue string, hub NotificationHub) *NotificationWorker {
	return &NotificationWorker{ch: ch, db: db, queue: queue, hub: hub}
}

// Run 启动通知推送工作者，开始消费队列中的消息。
// 该方法会阻塞当前 goroutine，直到 ctx 被取消或消费通道关闭。
// 启动时会自动执行数据库迁移，确保通知表存在。
//
// 参数：
//   - ctx: 上下文，用于控制工作者的生命周期
//
// 返回值：
//   - error: 启动失败或运行过程中的错误
func (w *NotificationWorker) Run(ctx context.Context) error {
	// 检查工作者是否已正确初始化
	if w == nil || w.ch == nil || w.db == nil {
		return errors.New("notification worker is not initialized")
	}
	if w.queue == "" {
		return errors.New("queue is required")
	}
	// 自动迁移通知表结构
	if err := w.db.WithContext(ctx).AutoMigrate(&Notification{}); err != nil {
		return err
	}
	// 注册消费者，开始从队列获取消息
	deliveries, err := w.ch.Consume(w.queue, "", false, false, false, false, nil)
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
func (w *NotificationWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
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
		// 处理消息
		if err := w.process(ctx, d); err != nil {
			// 已达最大重试次数，记录日志并丢弃消息
			if i >= maxRetries {
				log.Printf("notification worker: 重试 %d 次后仍失败, 丢弃: %v", maxRetries, err)
				_ = d.Ack(false)
				return
			}
			// 指数退避：1s, 2s, 4s
			wait := time.Duration(1<<uint(i)) * time.Second
			log.Printf("notification worker: 处理失败, %v 后重试 (%d/%d): %v", wait, i+1, maxRetries, err)
			time.Sleep(wait)
			continue
		}
		// 处理成功，确认消息
		_ = d.Ack(false)
		return
	}
}

// process 解析并处理通知事件消息。
// 根据消息的 routingKey 判断事件类型，生成对应的通知记录，
// 存入数据库后通过 Hub 推送给在线用户。
//
// 参数：
//   - ctx: 上下文
//   - d:   RabbitMQ 消息投递对象（包含消息体和路由键）
//
// 返回值：
//   - error: 处理失败时返回错误
func (w *NotificationWorker) process(ctx context.Context, d amqp.Delivery) error {
	body := d.Body
	// 空消息体直接丢弃
	if len(body) == 0 {
		return nil
	}
	routingKey := d.RoutingKey

	var notif *Notification

	// 根据路由键区分事件类型，生成对应的通知
	switch {
	case routingKey == "like.like":
		// 点赞事件：视频作者收到点赞通知
		var evt rabbitmq.LikeEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			return nil
		}
		if evt.UserID == 0 || evt.VideoID == 0 {
			return nil
		}
		// 查询视频作者ID
		var authorID uint
		if err := w.db.WithContext(ctx).Model(&struct {
			ID       uint
			AuthorID uint
		}{}).Table("videos").Where("id = ?", evt.VideoID).Select("author_id").Scan(&authorID).Error; err != nil {
			return err
		}
		// 作者不存在或自己给自己点赞，不生成通知
		if authorID == 0 || authorID == evt.UserID {
			return nil
		}
		notif = &Notification{RecipientID: authorID, SenderID: evt.UserID, Type: "like", TargetID: evt.VideoID, Content: "点赞了你的视频"}

	case routingKey == "comment.publish":
		// 评论事件：视频作者收到评论通知
		var evt rabbitmq.CommentEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			return nil
		}
		if evt.AuthorID == 0 || evt.VideoID == 0 {
			return nil
		}
		// 查询视频作者ID
		var authorID uint
		if err := w.db.WithContext(ctx).Model(&struct {
			ID       uint
			AuthorID uint
		}{}).Table("videos").Where("id = ?", evt.VideoID).Select("author_id").Scan(&authorID).Error; err != nil {
			return err
		}
		// 作者不存在或自己评论自己的视频，不生成通知
		if authorID == 0 || authorID == evt.AuthorID {
			return nil
		}
		notif = &Notification{RecipientID: authorID, SenderID: evt.AuthorID, Type: "comment", TargetID: evt.VideoID, Content: "评论了你的视频"}

	case routingKey == "social.follow":
		// 关注事件：被关注者收到新粉丝通知
		var evt rabbitmq.SocialEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			return nil
		}
		if evt.FollowerID == 0 || evt.VloggerID == 0 {
			return nil
		}
		notif = &Notification{RecipientID: evt.VloggerID, SenderID: evt.FollowerID, Type: "follow", TargetID: evt.FollowerID, Content: "关注了你"}
	}

	// 没有匹配的通知类型，直接返回
	if notif == nil {
		return nil
	}
	// 将通知存入数据库
	if err := w.db.WithContext(ctx).Create(notif).Error; err != nil {
		return err
	}
	// 如果 Hub 存在，实时推送给在线用户
	if w.hub != nil {
		w.hub.Push(notif.RecipientID, notif)
	}
	return nil
}
