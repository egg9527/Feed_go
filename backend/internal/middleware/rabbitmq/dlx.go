package rabbitmq

import (
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// DLXExchange 死信交换机名称，所有队列的死信消息都会路由到该交换机
	DLXExchange   = "dlx.events"
	// MaxRetryCount 消息最大重试次数，超过该次数的消息将被视为死信
	MaxRetryCount = 3
)

// DeclareDLX 声明死信交换机和对应的死信队列
//
// 为指定的业务队列创建对应的死信队列（DLQ），用于存放处理失败或超时的消息。
// 死信队列命名规则为：原队列名 + ".dlx"
// 死信交换机使用 Topic 类型，通过 "#" 通配符绑定所有路由键。
//
// 参数：
//   - ch: RabbitMQ 通道
//   - queueName: 原业务队列名称，用于生成死信队列名
//
// 返回值：
//   - error: 声明失败时的错误信息
func DeclareDLX(ch *amqp.Channel, queueName string) error {
	// 通道为空直接返回
	if ch == nil {
		return nil
	}
	// 声明死信交换机（Topic 类型，持久化）
	if err := ch.ExchangeDeclare(
		DLXExchange, "topic", true, false, false, false, nil,
	); err != nil {
		return err
	}
	// 死信队列名称 = 原队列名 + ".dlx"
	dlxQueue := queueName + ".dlx"
	// 声明死信队列（持久化）
	_, err := ch.QueueDeclare(
		dlxQueue, true, false, false, false, nil,
	)
	if err != nil {
		return err
	}
	// 将死信队列绑定到死信交换机，使用 "#" 匹配所有路由键
	if err := ch.QueueBind(dlxQueue, "#", DLXExchange, false, nil); err != nil {
		return err
	}
	log.Printf("DLX ready: exchange=%s queue=%s", DLXExchange, dlxQueue)
	return nil
}

// GetRetryCount 从 AMQP x-death header 中提取当前消息已被重试的次数
//
// 当消息成为死信时，RabbitMQ 会在消息头中添加 x-death 信息，
// 其中包含消息被拒绝的次数。该函数从中提取重试计数，
// 用于判断是否还需要继续重试。
//
// 参数：
//   - d: AMQP 消息投递对象，包含消息头信息
//
// 返回值：
//   - int: 消息已重试的次数，若无法获取则返回 0
func GetRetryCount(d amqp.Delivery) int {
	// 从消息头中获取 x-death 数组
	deaths, ok := d.Headers["x-death"].([]interface{})
	if !ok || len(deaths) == 0 {
		return 0
	}
	// 获取第一条死亡记录
	death, ok := deaths[0].(amqp.Table)
	if !ok {
		return 0
	}
	// 从死亡记录中提取重试次数
	count, ok := death["count"].(int64)
	if !ok {
		return 0
	}
	return int(count)
}
