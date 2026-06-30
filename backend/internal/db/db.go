// Package db 数据库连接模块，负责MySQL数据库的连接创建、自动迁移和连接关闭，
// 使用GORM作为ORM框架，提供数据库操作的基础设施。
package db

import (
	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/message"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"
	"fmt"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// NewDB 根据数据库配置创建并返回一个新的GORM数据库连接
//
// 参数:
//   - dbcfg: 数据库配置结构体，包含主机、端口、用户名、密码和数据库名等信息
//
// 返回值:
//   - *gorm.DB: 创建成功的GORM数据库连接对象
//   - error: 创建连接失败时返回错误信息
func NewDB(dbcfg config.DatabaseConfig) (*gorm.DB, error) {
	// 构建MySQL数据源名称（DSN）字符串
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		dbcfg.User, dbcfg.Password, dbcfg.Host, dbcfg.Port, dbcfg.DBName)

	// 使用GORM打开MySQL数据库连接
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, err
	}

	return db, nil
}

// AutoMigrate 自动执行数据库表迁移，根据模型结构体创建或更新数据库表结构
//
// 参数:
//   - db: GORM数据库连接对象
//
// 返回值:
//   - error: 迁移失败时返回错误信息
func AutoMigrate(db *gorm.DB) error {
	// 自动迁移所有业务模型的表结构
	return db.AutoMigrate(
		&account.Account{},    // 账号表
		&video.Video{},        // 视频表
		&video.Like{},         // 点赞表
		&video.Comment{},      // 评论表
		&social.Social{},      // 社交关系表
		&video.OutboxMsg{},    // 发件箱消息表
		&video.Tag{},          // 标签表
		&video.VideoTag{},     // 视频标签关联表
		&message.Message{},    // 消息表
		&worker.Notification{}, // 通知表
	)
}

// CloseDB 关闭数据库连接，释放相关资源
//
// 参数:
//   - db: GORM数据库连接对象
//
// 返回值:
//   - error: 关闭连接失败时返回错误信息
func CloseDB(db *gorm.DB) error {
	// 从GORM连接中获取底层的sql.DB对象
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	// 关闭数据库连接
	return sqlDB.Close()
}
