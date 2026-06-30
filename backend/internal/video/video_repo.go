// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"errors"

	"gorm.io/gorm"
)

// VideoRepository 视频数据访问层，封装视频相关的数据库操作。
type VideoRepository struct {
	// db GORM 数据库连接实例
	db *gorm.DB
}

// NewVideoRepository 创建并返回一个新的视频数据访问层实例。
//
// 参数:
//   - db: GORM 数据库连接实例
//
// 返回值:
//   - *VideoRepository: 视频数据访问层指针
func NewVideoRepository(db *gorm.DB) *VideoRepository {
	return &VideoRepository{db: db}
}

// CreateVideo 创建新的视频记录。
//
// 参数:
//   - ctx: 上下文对象，用于控制请求生命周期
//   - video: 视频实体指针，包含要创建的视频信息
//
// 返回值:
//   - error: 操作失败时返回错误信息，成功时返回 nil
func (vr *VideoRepository) CreateVideo(ctx context.Context, video *Video) error {
	// 使用 GORM 创建视频记录
	if err := vr.db.WithContext(ctx).Create(video).Error; err != nil {
		return err
	}
	return nil
}

// CreateMsg 创建发件箱消息记录，用于事务性发件箱模式。
//
// 参数:
//   - ctx: 上下文对象
//   - Msg: 发件箱消息实体指针
//
// 返回值:
//   - error: 操作失败时返回错误信息，成功时返回 nil
func (vr *VideoRepository) CreateMsg(ctx context.Context, Msg *OutboxMsg) error {
	// 创建发件箱消息
	if err := vr.db.WithContext(ctx).Create(Msg).Error; err != nil {
		return err
	}
	return nil
}

// DeleteVideo 根据视频ID删除视频记录。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 要删除的视频ID
//
// 返回值:
//   - error: 操作失败时返回错误信息，成功时返回 nil
func (vr *VideoRepository) DeleteVideo(ctx context.Context, id uint) error {
	// 根据主键删除视频
	if err := vr.db.WithContext(ctx).Delete(&Video{}, id).Error; err != nil {
		return err
	}
	return nil
}

// ListByAuthorID 根据作者ID查询视频列表，按创建时间倒序排列，最多返回200条。
//
// 参数:
//   - ctx: 上下文对象
//   - authorID: 作者ID
//
// 返回值:
//   - []Video: 视频列表
//   - error: 查询失败时返回错误信息
func (vr *VideoRepository) ListByAuthorID(ctx context.Context, authorID int64) ([]Video, error) {
	var videos []Video
	// 按作者ID查询，按创建时间倒序，限制200条
	if err := vr.db.WithContext(ctx).
		Where("author_id = ?", authorID).
		Order("create_time desc").
		Limit(200).
		Find(&videos).Error; err != nil {
		return nil, err
	}
	return videos, nil
}

// GetByID 根据视频ID获取视频详情。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//
// 返回值:
//   - *Video: 视频实体指针，未找到时返回 nil
//   - error: 查询失败时返回错误信息
func (vr *VideoRepository) GetByID(ctx context.Context, id uint) (*Video, error) {
	var video Video
	// 根据主键查询视频
	if err := vr.db.WithContext(ctx).First(&video, id).Error; err != nil {
		return (*Video)(nil), err
	}
	return &video, nil
}

// UpdateLikesCount 更新视频的点赞总数。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - likesCount: 更新后的点赞总数
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vr *VideoRepository) UpdateLikesCount(ctx context.Context, id uint, likesCount int64) error {
	// 更新点赞数字段
	if err := vr.db.WithContext(ctx).Model(&Video{}).
		Where("id = ?", id).
		Update("likes_count", likesCount).Error; err != nil {
		return err
	}
	return nil
}

// IsExist 检查指定ID的视频是否存在。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//
// 返回值:
//   - bool: true 表示存在，false 表示不存在
//   - error: 查询失败时返回错误信息
func (vr *VideoRepository) IsExist(ctx context.Context, id uint) (bool, error) {
	var video Video
	// 根据主键查询视频
	if err := vr.db.WithContext(ctx).First(&video, id).Error; err != nil {
		// 如果是记录未找到错误，返回 false 而非错误
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// UpdatePopularity 直接更新视频的热度值（增加指定的变化量）。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - change: 热度变化量（正数增加，负数减少）
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vr *VideoRepository) UpdatePopularity(ctx context.Context, id uint, change int64) error {
	// 使用表达式原子更新热度值
	if err := vr.db.WithContext(ctx).Model(&Video{}).
		Where("id = ?", id).
		Update("popularity", gorm.Expr("popularity + ?", change)).Error; err != nil {
		return err
	}
	return nil
}

// ChangeLikesCount 原子性地修改视频点赞数，确保点赞数不会小于0。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - change: 点赞数变化量（正数增加，负数减少）
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vr *VideoRepository) ChangeLikesCount(ctx context.Context, id uint, change int64) error {
	// 使用 GREATEST 确保点赞数不会为负数
	if err := vr.db.WithContext(ctx).Model(&Video{}).
		Where("id = ?", id).
		UpdateColumn("likes_count", gorm.Expr("GREATEST(likes_count + ?, 0)", change)).Error; err != nil {
		return err
	}
	return nil
}

// ChangePopularity 原子性地修改视频热度值，确保热度不会小于0。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - change: 热度变化量（正数增加，负数减少）
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vr *VideoRepository) ChangePopularity(ctx context.Context, id uint, change int64) error {
	// 使用 GREATEST 确保热度值不会为负数
	if err := vr.db.WithContext(ctx).Model(&Video{}).
		Where("id = ?", id).
		UpdateColumn("popularity", gorm.Expr("GREATEST(popularity + ?, 0)", change)).Error; err != nil {
		return err
	}
	return nil
}

// CountByAuthor 统计指定作者发布的视频数量。
//
// 参数:
//   - ctx: 上下文对象
//   - authorID: 作者ID
//
// 返回值:
//   - int64: 视频数量
//   - error: 查询失败时返回错误信息
func (vr *VideoRepository) CountByAuthor(ctx context.Context, authorID uint) (int64, error) {
	var count int64
	// 统计作者的视频数量
	if err := vr.db.WithContext(ctx).Model(&Video{}).Where("author_id = ?", authorID).Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
}

// TotalLikesByAuthor 统计指定作者所有视频的总点赞数。
//
// 参数:
//   - ctx: 上下文对象
//   - authorID: 作者ID
//
// 返回值:
//   - int64: 总点赞数，无视频时返回0
//   - error: 查询失败时返回错误信息
func (vr *VideoRepository) TotalLikesByAuthor(ctx context.Context, authorID uint) (int64, error) {
	var total int64
	// 使用 SUM 聚合函数统计总点赞数，COALESCE 处理空值情况
	if err := vr.db.WithContext(ctx).Model(&Video{}).Where("author_id = ?", authorID).Select("COALESCE(SUM(likes_count), 0)").Scan(&total).Error; err != nil {
		return 0, err
	}
	return total, nil
}
