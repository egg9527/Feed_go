// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import "time"

// Comment 表示评论实体，存储用户对视频的评论内容。
type Comment struct {
	// ID 评论唯一标识，主键
	ID uint `gorm:"primaryKey" json:"id"`
	// Username 评论者用户名
	Username string `gorm:"index" json:"username"`
	// VideoID 所属视频ID
	VideoID uint `gorm:"index" json:"video_id"`
	// AuthorID 评论者的用户ID
	AuthorID uint `gorm:"index" json:"author_id"`
	// Content 评论内容
	Content string `gorm:"type:text" json:"content"`
	// CreatedAt 评论创建时间，自动生成
	CreatedAt time.Time `gorm:"autoCreateTime" json:"created_at"`
}

// PublishCommentRequest 发布评论的请求参数
type PublishCommentRequest struct {
	// VideoID 视频ID
	VideoID uint `json:"video_id"`
	// Content 评论内容
	Content string `json:"content"`
}

// DeleteCommentRequest 删除评论的请求参数
type DeleteCommentRequest struct {
	// CommentID 要删除的评论ID
	CommentID uint `json:"comment_id"`
}

// GetAllCommentsRequest 获取视频所有评论的请求参数
type GetAllCommentsRequest struct {
	// VideoID 视频ID
	VideoID uint `json:"video_id"`
}
