// Package rabbitmq 提供 RabbitMQ 消息队列中间件的封装
//
// 该包实现了与 RabbitMQ 的连接管理、交换机/队列声明、消息发布等功能，
// 支持死信队列（DLX）机制用于消息重试和失败处理。
// 主要功能包括：
// - RabbitMQ 连接与通道管理
// - Topic 类型交换机与队列的声明与绑定
// - JSON 格式消息的发布
// - 死信交换机（DLX）的自动配置
package rabbitmq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"feedsystem_video_go/internal/config"
	"log"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitMQ 只管理 Connection，Channel 由各组件按需创建
//
// 该结构体封装了 RabbitMQ 的连接对象，负责维护与 RabbitMQ 服务端的长连接。
// 通道（Channel）由各个业务组件按需创建，实现连接复用和通道隔离。
//
// 字段说明：
//   - Conn: RabbitMQ 连接对象指针，用于创建通道
type RabbitMQ struct {
	Conn *amqp.Connection
}

// NewRabbitMQ 创建并初始化 RabbitMQ 连接
//
// 根据配置信息建立与 RabbitMQ 服务端的连接，返回 RabbitMQ 实例。
// 如果配置为空或连接失败，则返回错误。
//
// 参数：
//   - cfg: RabbitMQ 配置信息，包含地址、端口、用户名、密码等
//
// 返回值：
//   - *RabbitMQ: 初始化成功的 RabbitMQ 实例
//   - error: 初始化失败时的错误信息
func NewRabbitMQ(cfg *config.RabbitMQConfig) (*RabbitMQ, error) {
	// 检查配置是否为空
	if cfg == nil {
		return nil, errors.New("rabbitmq config is nil")
	}
	// 构建 AMQP 连接 URL
	url := "amqp://" + cfg.Username + ":" + cfg.Password + "@" + cfg.Host + ":" + strconv.Itoa(cfg.Port) + "/"
	// 建立连接
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	return &RabbitMQ{Conn: conn}, nil
}

// Close 关闭 RabbitMQ 连接
//
// 安全地关闭 RabbitMQ 连接，防止资源泄漏。
// 如果实例或连接为空，则直接返回 nil，不会报错。
//
// 返回值：
//   - error: 关闭连接时的错误信息
func (r *RabbitMQ) Close() error {
	// 安全检查：实例为空直接返回
	if r == nil {
		return nil
	}
	// 关闭连接
	if r.Conn != nil {
		return r.Conn.Close()
	}
	return nil
}

// NewChannel 创建一个新的 RabbitMQ 通道
//
// 从已有的连接中创建一个新的通道（Channel），各业务组件应独立创建通道使用。
// 如果连接未初始化，则返回错误。
//
// 返回值：
//   - *amqp.Channel: 新创建的通道对象
//   - error: 创建通道失败时的错误信息
func (r *RabbitMQ) NewChannel() (*amqp.Channel, error) {
	// 检查连接是否已初始化
	if r == nil || r.Conn == nil {
		return nil, errors.New("rabbitmq connection is not initialized")
	}
	// 创建新通道
	return r.Conn.Channel()
}

// DeclareTopic 声明 Topic 类型的交换机和队列，并进行绑定
//
// 该函数会完成以下工作：
// 1. 声明 Topic 类型的持久化交换机
// 2. 声明持久化队列，并配置死信交换机
// 3. 将队列通过 bindingKey 绑定到交换机
// 4. 声明对应的死信队列（DLX）
//
// 参数：
//   - ch: RabbitMQ 通道
//   - exchange: 交换机名称
//   - queue: 队列名称
//   - bindingKey: 绑定键（支持通配符）
//
// 返回值：
//   - error: 声明或绑定失败时的错误信息
func DeclareTopic(ch *amqp.Channel, exchange string, queue string, bindingKey string) error {
	// 检查通道是否已初始化
	if ch == nil {
		return errors.New("channel is not initialized")
	}
	// 检查必要参数
	if exchange == "" || queue == "" || bindingKey == "" {
		return errors.New("exchange/queue/bindingKey is required")
	}

	// 声明 Topic 类型的持久化交换机
	if err := ch.ExchangeDeclare(
		exchange,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}

	// 声明持久化队列，并配置死信交换机
	q, err := ch.QueueDeclare(
		queue,
		true,
		false,
		false,
		false,
		amqp.Table{"x-dead-letter-exchange": DLXExchange},
	)
	if err != nil {
		return err
	}

	// 将队列绑定到交换机
	if err := ch.QueueBind(
		q.Name,
		bindingKey,
		exchange,
		false,
		nil,
	); err != nil {
		return err
	}
	// 声明对应的死信队列，失败只记录日志不影响主流程
	if err := DeclareDLX(ch, queue); err != nil {
		log.Printf("DLX declare failed for %s: %v", queue, err)
	}
	return nil
}

// PublishJSON 以 JSON 格式发布消息到指定的交换机
//
// 将 payload 序列化为 JSON 格式，然后通过指定的交换机和路由键发布消息。
// 消息设置为持久化模式，并包含时间戳。
//
// 参数：
//   - ctx: 上下文，用于控制请求生命周期
//   - ch: RabbitMQ 通道
//   - exchange: 目标交换机名称
//   - routingKey: 路由键
//   - payload: 消息内容，将被序列化为 JSON
//
// 返回值：
//   - error: 序列化或发布失败时的错误信息
func PublishJSON(ctx context.Context, ch *amqp.Channel, exchange string, routingKey string, payload any) error {
	// 检查通道是否已初始化
	if ch == nil {
		return errors.New("channel is not initialized")
	}
	// 检查必要参数
	if exchange == "" || routingKey == "" {
		return errors.New("exchange and routingKey are required")
	}
	// 将 payload 序列化为 JSON
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	// 发布持久化的 JSON 消息
	return ch.PublishWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now(),
		Body:         b,
	})
}

// newEventID 生成指定长度的随机事件 ID
//
// 使用加密安全的随机数生成器生成十六进制编码的事件 ID，
// 用于唯一标识每条消息事件。
//
// 参数：
//   - n: 随机字节数，最终生成的字符串长度为 2*n
//
// 返回值：
//   - string: 十六进制编码的随机字符串
//   - error: 随机数生成失败时的错误信息
func newEventID(n int) (string, error) {
	// 分配随机字节缓冲区
	b := make([]byte, n)
	// 读取加密安全的随机字节
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	// 编码为十六进制字符串
	return hex.EncodeToString(b), nil
}
