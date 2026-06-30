// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"

	"gorm.io/gorm"
)

// CommentRepository 评论数据访问层，封装评论相关的数据库操作。
type CommentRepository struct {
	// db GORM 数据库连接实例
	db *gorm.DB
}

// NewCommentRepository 创建并返回一个新的评论数据访问层实例。
//
// 参数:
//   - db: GORM 数据库连接实例
//
// 返回值:
//   - *CommentRepository: 评论数据访问层指针
func NewCommentRepository(db *gorm.DB) *CommentRepository {
	return &CommentRepository{db: db}
}

// CreateComment 创建新的评论记录。
//
// 参数:
//   - ctx: 上下文对象
//   - comment: 评论实体指针
//
// 返回值:
//   - error: 创建失败时返回错误信息
func (r *CommentRepository) CreateComment(ctx context.Context, comment *Comment) error {
	// 创建评论记录
	return r.db.WithContext(ctx).Create(comment).Error
}

// DeleteComment 删除指定的评论记录。
//
// 参数:
//   - ctx: 上下文对象
//   - comment: 评论实体指针，需包含主键ID
//
// 返回值:
//   - error: 删除失败时返回错误信息
func (r *CommentRepository) DeleteComment(ctx context.Context, comment *Comment) error {
	// 根据主键删除评论
	return r.db.WithContext(ctx).Delete(comment).Error
}

// GetAllComments 获取视频的所有评论，按创建时间升序排列，最多200条。
//
// 参数:
//   - ctx: 上下文对象
//   - videoID: 视频ID
//
// 返回值:
//   - []Comment: 评论列表
//   - error: 查询失败时返回错误信息
func (r *CommentRepository) GetAllComments(ctx context.Context, videoID uint) ([]Comment, error) {
	var comments []Comment
	// 按视频ID查询评论，按创建时间升序，限制200条
	err := r.db.WithContext(ctx).
		Where("video_id = ?", videoID).
		Order("created_at asc").
		Limit(200).
		Find(&comments).Error
	return comments, err
}

// IsExist 检查指定ID的评论是否存在。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 评论ID
//
// 返回值:
//   - bool: true 表示存在，false 表示不存在
//   - error: 查询失败时返回错误信息
func (r *CommentRepository) IsExist(ctx context.Context, id uint) (bool, error) {
	var comment Comment
	// 根据主键查询评论
	if err := r.db.WithContext(ctx).First(&comment, id).Error; err != nil {
		// 记录未找到时返回 false
		if err == gorm.ErrRecordNotFound {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// GetByID 根据评论ID获取评论详情。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 评论ID
//
// 返回值:
//   - *Comment: 评论实体指针，未找到时返回 nil
//   - error: 查询失败时返回错误信息
func (r *CommentRepository) GetByID(ctx context.Context, id uint) (*Comment, error) {
	var comment Comment
	// 根据主键查询评论
	if err := r.db.WithContext(ctx).First(&comment, id).Error; err != nil {
		// 记录未找到时返回 nil, nil
		if err == gorm.ErrRecordNotFound {
			return nil, nil
		}
		return nil, err
	}
	return &comment, nil
}
