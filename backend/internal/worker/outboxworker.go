// Package worker 提供各类后台工作者（Worker）的实现，
// 负责异步消费消息队列中的事件并执行相应的业务逻辑，
// 包括关注、点赞、评论、热度更新、通知推送等功能。
package worker

import (
	"context"
	"encoding/json"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"time"

	oredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

// StartOutboxPoller 启动发件箱（Outbox）轮询器。
// 轮询器会持续扫描数据库中状态为 pending 的发件箱消息，
// 将其投递到时间线消息队列中，投递成功后删除该消息。
// 采用发件箱模式保证数据库事务与消息投递的最终一致性。
//
// 参数：
//   - db:  数据库连接实例，用于读取和删除发件箱消息
//   - tmq: 时间线消息队列客户端，用于投递视频到时间线
func StartOutboxPoller(db *gorm.DB, tmq *rabbitmq.TimelineMQ) {
	// 参数校验：数据库和消息队列均不能为空
	if db == nil || tmq == nil {
		log.Printf("Outbox poller disabled: timeline mq is not initialized")
		return
	}

	// 启动后台 goroutine 进行轮询
	go func() {
		for {
			var messages []video.OutboxMsg

			// 查询所有待处理的发件箱消息，按创建时间升序，每次最多取100条
			err := db.Where("status = ?", "pending").Order("create_time ASC").Limit(100).Find(&messages).Error

			// 查询出错或没有待处理消息，等待1秒后继续轮询
			if err != nil || len(messages) == 0 {
				time.Sleep(1 * time.Second)
				continue
			}

			// 逐条处理发件箱消息
			for _, msg := range messages {
				// 将视频投递到时间线消息队列
				err := tmq.PublishVideo(context.Background(), msg.VideoID, msg.CreateTime)

				if err == nil {
					// 投递成功，从数据库中删除该发件箱消息
					if err := db.Delete(&msg).Error; err != nil {
						log.Printf("删除 outbox 消息失败: id=%d, err=%v", msg.ID, err)
					}
				} else {
					// 投递失败，记录日志（消息会保留在数据库中，下次轮询继续尝试）
					log.Printf("投递MQ失败: VideoID: %d, err: %v", msg.VideoID, err)
				}
			}
		}
	}()
}

// StartConsumer 启动时间线消费者。
// 消费者从时间线消息队列中消费视频发布事件，
// 将视频写入 Redis 的全局时间线 ZSet 中（按创建时间排序），
// 并维护时间线的最大长度（最多保留1000条）。
// 消费者具备自动重连机制，当 Channel 断开时会自动重连。
//
// 参数：
//   - tmq:         时间线消息队列客户端
//   - queueName:   消费的队列名称
//   - redisClient: Redis 客户端，用于操作时间线缓存
//   - rmq:         RabbitMQ 客户端，用于创建消费通道
func StartConsumer(tmq *rabbitmq.TimelineMQ, queueName string, redisClient *rediscache.Client, rmq *rabbitmq.RabbitMQ) {
	// 参数校验：消息队列客户端不能为空
	if tmq == nil || rmq == nil || rmq.Conn == nil {
		log.Printf("Timeline consumer disabled: rabbitmq is not initialized")
		return
	}
	// 参数校验：Redis 客户端不能为空
	if redisClient == nil {
		log.Printf("Timeline consumer disabled: redis is not initialized")
		return
	}

	// 启动后台 goroutine 进行消费
	go func() {
		// 外层循环：Channel 断开后自动重连
		for {
			// 每次重连创建独立的 Channel，不与发布者共用
			ch, err := rmq.NewChannel()
			if err != nil {
				log.Printf("Timeline consumer: 创建 Channel 失败: %v, 5秒后重试", err)
				time.Sleep(5 * time.Second)
				continue
			}

			// 设置 QoS：预取10条消息，实现简单的流量控制
			if err := ch.Qos(10, 0, false); err != nil {
				log.Printf("Timeline consumer: QoS 设置失败: %v", err)
			}

			// 注册消费者，开始从队列获取消息
			msgs, err := ch.Consume(queueName, "", false, false, false, false, nil)
			if err != nil {
				log.Printf("Timeline consumer: 注册消费失败: %v, 5秒后重试", err)
				ch.Close()
				time.Sleep(5 * time.Second)
				continue
			}

			log.Printf("Timeline consumer 已启动, queue=%s", queueName)

			// 内层循环：持续消费消息
			for msg := range msgs {
				var event rabbitmq.TimelineEvent
				// 反序列化消息体
				if err := json.Unmarshal(msg.Body, &event); err != nil {
					log.Printf("Timeline consumer: 反序列化失败: %v", err)
					msg.Ack(false)
					continue
				}

				// 设置操作超时，避免 Redis 操作阻塞过久
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				// 构造全局时间线的 Redis Key
				timelineKey := redisClient.Key("feed:global_timeline")
				// 将视频ID及其创建时间写入 ZSet，分数为创建时间戳
				err = redisClient.ZAdd(ctx, timelineKey, oredis.Z{
					Score:  float64(event.CreateTime),
					Member: fmt.Sprintf("%d", event.VideoID),
				})

				if err != nil {
					// 写入失败，否定应答并重新入队
					log.Printf("Timeline consumer: 写入Zset失败: %v", err)
					msg.Nack(false, true)
					cancel()
					continue
				}

				// 维护 ZSet 大小，只保留最新的1000条（删除排名0到-1001的元素，即保留最后1000个）
				if err := redisClient.ZRemRangeByRank(ctx, timelineKey, 0, -1001); err != nil {
					log.Printf("Timeline consumer: ZRem失败: %v", err)
				}

				// 处理成功，确认消息
				msg.Ack(false)
				cancel()
			}

			// msgs channel 关闭说明 AMQP Channel 断开，关闭并重连
			ch.Close()
			log.Printf("Timeline consumer: Channel 断开, 5秒后重连...")
			time.Sleep(5 * time.Second)
		}
	}()
}
