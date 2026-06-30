// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import "time"

// Like 表示点赞实体，记录用户对视频的点赞行为。
// 视频ID和账号ID组成联合唯一索引，确保同一用户对同一视频只能点赞一次。
type Like struct {
	// ID 点赞记录唯一标识，主键
	ID uint `gorm:"primaryKey" json:"id"`
	// VideoID 被点赞的视频ID
	VideoID uint `gorm:"uniqueIndex:idx_like_video_account;not null" json:"video_id"`
	// AccountID 点赞用户的账号ID
	AccountID uint `gorm:"uniqueIndex:idx_like_video_account;not null" json:"account_id"`
	// CreatedAt 点赞时间
	CreatedAt time.Time `json:"created_at"`
}

// LikeRequest 点赞操作的请求参数
type LikeRequest struct {
	// VideoID 要点赞的视频ID
	VideoID uint `json:"video_id"`
}
