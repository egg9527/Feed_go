// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import "time"

// Video 表示视频实体，存储视频的基本信息、作者信息、播放地址和统计数据。
type Video struct {
	// ID 视频唯一标识，主键
	ID uint `gorm:"primaryKey" json:"id"`
	// AuthorID 作者的用户ID
	AuthorID uint `gorm:"index;not null" json:"author_id"`
	// Username 作者用户名
	Username string `gorm:"type:varchar(255);not null" json:"username"`
	// Title 视频标题
	Title string `gorm:"type:varchar(255);not null" json:"title"`
	// Description 视频描述信息，可选
	Description string `gorm:"type:varchar(255);" json:"description,omitempty"`
	// PlayURL 视频播放地址
	PlayURL string `gorm:"type:varchar(255);not null" json:"play_url"`
	// CoverURL 视频封面图地址
	CoverURL string `gorm:"type:varchar(255);not null" json:"cover_url"`
	// CreateTime 视频创建时间，自动生成
	CreateTime time.Time `gorm:"autoCreateTime;index:idx_videos_create_time,sort:desc;index:idx_videos_popularity_time_id,priority:2,sort:desc" json:"create_time"`
	// LikesCount 点赞总数
	LikesCount int64 `gorm:"column:likes_count;not null;default:0;index:idx_videos_likes_count_id,priority:1,sort:desc" json:"likes_count"`
	// Popularity 热度值，用于热门推荐排序
	Popularity int64 `gorm:"column:popularity;not null;default:0;index:idx_videos_popularity_time_id,priority:1,sort:desc" json:"popularity"`
}

// PublishVideoRequest 发布视频的请求参数
type PublishVideoRequest struct {
	// Title 视频标题
	Title string `json:"title"`
	// Description 视频描述
	Description string `json:"description"`
	// PlayURL 视频播放地址
	PlayURL string `json:"play_url"`
	// CoverURL 视频封面地址
	CoverURL string `json:"cover_url"`
}

// DeleteVideoRequest 删除视频的请求参数
type DeleteVideoRequest struct {
	// ID 要删除的视频ID
	ID uint `json:"id"`
}

// ListByAuthorIDRequest 根据作者ID查询视频列表的请求参数
type ListByAuthorIDRequest struct {
	// AuthorID 作者ID
	AuthorID uint `json:"author_id"`
}

// GetDetailRequest 获取视频详情的请求参数
type GetDetailRequest struct {
	// ID 视频ID
	ID uint `json:"id"`
}

// UpdateLikesCountRequest 更新视频点赞数的请求参数
type UpdateLikesCountRequest struct {
	// ID 视频ID
	ID uint `json:"id"`
	// LikesCount 更新后的点赞数
	LikesCount int64 `json:"likes_count"`
}

// OutboxMsg 发件箱消息，用于实现事务性发件箱模式，
// 确保数据库操作和消息发送的一致性。
type OutboxMsg struct {
	// ID 消息唯一标识，主键
	ID uint `gorm:"primaryKey"`
	// VideoID 关联的视频ID
	VideoID uint `gorm:"index"`
	// EventType 事件类型，如 "video_published"
	EventType string `gorm:"type:varchar(50)"`
	// CreateTime 消息创建时间
	CreateTime time.Time `gorm:"autoCreateTime"`
	// Status 消息状态，如 "pending"、"sent"
	Status string `gorm:"type:varchar(50);index"`
}
