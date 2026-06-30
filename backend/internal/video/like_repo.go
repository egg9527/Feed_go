// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"errors"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// LikeRepository 点赞数据访问层，封装点赞相关的数据库操作。
type LikeRepository struct {
	// db GORM 数据库连接实例
	db *gorm.DB
}

// NewLikeRepository 创建并返回一个新的点赞数据访问层实例。
//
// 参数:
//   - db: GORM 数据库连接实例
//
// 返回值:
//   - *LikeRepository: 点赞数据访问层指针
func NewLikeRepository(db *gorm.DB) *LikeRepository {
	return &LikeRepository{db: db}
}

// Like 创建点赞记录。
//
// 参数:
//   - ctx: 上下文对象
//   - like: 点赞实体指针
//
// 返回值:
//   - error: 操作失败时返回错误信息
func (r *LikeRepository) Like(ctx context.Context, like *Like) error {
	// 创建点赞记录
	return r.db.WithContext(ctx).Create(like).Error
}

// Unlike 取消点赞，根据视频ID和账号ID删除点赞记录。
//
// 参数:
//   - ctx: 上下文对象
//   - like: 点赞实体指针，包含视频ID和账号ID
//
// 返回值:
//   - error: 操作失败时返回错误信息
func (r *LikeRepository) Unlike(ctx context.Context, like *Like) error {
	// 根据视频ID和账号ID删除点赞记录
	return r.db.WithContext(ctx).
		Where("video_id = ? AND account_id = ?", like.VideoID, like.AccountID).
		Delete(&Like{}).Error
}

// LikeIgnoreDuplicate 尝试创建点赞记录，如果已存在则忽略重复键错误。
// 用于确保点赞操作的幂等性。
//
// 参数:
//   - ctx: 上下文对象
//   - like: 点赞实体指针
//
// 返回值:
//   - created: true 表示新创建了点赞记录，false 表示已存在
//   - err: 非重复键错误时返回错误信息
func (r *LikeRepository) LikeIgnoreDuplicate(ctx context.Context, like *Like) (created bool, err error) {
	// 参数校验，无效参数直接返回
	if like == nil || like.VideoID == 0 || like.AccountID == 0 {
		return false, nil
	}
	// 尝试创建点赞记录
	err = r.db.WithContext(ctx).Create(like).Error
	if err == nil {
		// 创建成功
		return true, nil
	}
	// 检查是否为 MySQL 重复键错误（错误码 1062）
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
		// 重复点赞，视为成功但未创建新记录
		return false, nil
	}
	// 其他错误
	return false, err
}

// DeleteByVideoAndAccount 根据视频ID和账号ID删除点赞记录，返回是否实际删除了记录。
//
// 参数:
//   - ctx: 上下文对象
//   - videoID: 视频ID
//   - accountID: 账号ID
//
// 返回值:
//   - deleted: true 表示成功删除，false 表示记录不存在
//   - err: 删除失败时返回错误信息
func (r *LikeRepository) DeleteByVideoAndAccount(ctx context.Context, videoID, accountID uint) (deleted bool, err error) {
	// 参数校验
	if videoID == 0 || accountID == 0 {
		return false, nil
	}
	// 删除点赞记录
	res := r.db.WithContext(ctx).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Delete(&Like{})
	// 根据受影响行数判断是否实际删除了记录
	return res.RowsAffected > 0, res.Error
}

// IsLiked 检查指定用户是否已点赞指定视频。
//
// 参数:
//   - ctx: 上下文对象
//   - videoID: 视频ID
//   - accountID: 账号ID
//
// 返回值:
//   - bool: true 表示已点赞，false 表示未点赞
//   - error: 查询失败时返回错误信息
func (r *LikeRepository) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
	var count int64
	// 统计匹配的点赞记录数
	err := r.db.WithContext(ctx).Model(&Like{}).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Count(&count).Error
	if err != nil {
		return false, err
	}
	// 计数大于0表示已点赞
	return count > 0, nil
}

// BatchGetLiked 批量查询用户对多个视频的点赞状态。
//
// 参数:
//   - ctx: 上下文对象
//   - videoIDs: 视频ID列表
//   - accountID: 账号ID
//
// 返回值:
//   - map[uint]bool: 视频ID到点赞状态的映射
//   - error: 查询失败时返回错误信息
func (r *LikeRepository) BatchGetLiked(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]bool, error) {
	likeMap := make(map[uint]bool)
	// 空列表直接返回空 map
	if len(videoIDs) == 0 {
		return likeMap, nil
	}
	// 无效账号ID直接返回空 map
	if accountID == 0 {
		return likeMap, nil
	}
	var likes []Like
	// 批量查询点赞记录
	err := r.db.WithContext(ctx).Model(&Like{}).
		Where("video_id IN ? AND account_id = ?", videoIDs, accountID).
		Find(&likes).Error
	if err != nil {
		return nil, err
	}
	// 将查询结果转换为 map
	for _, like := range likes {
		likeMap[like.VideoID] = true
	}
	return likeMap, nil
}

// ListLikedVideos 查询用户点赞过的视频列表，按点赞时间倒序排列，最多200条。
//
// 参数:
//   - ctx: 上下文对象
//   - accountID: 账号ID
//
// 返回值:
//   - []Video: 用户点赞的视频列表
//   - error: 查询失败时返回错误信息
func (r *LikeRepository) ListLikedVideos(ctx context.Context, accountID uint) ([]Video, error) {
	var videos []Video
	// 无效账号ID直接返回空列表
	if accountID == 0 {
		return videos, nil
	}
	// 通过 JOIN 关联点赞表和视频表，按点赞时间倒序
	err := r.db.WithContext(ctx).
		Model(&Video{}).
		Joins("JOIN likes ON likes.video_id = videos.id").
		Where("likes.account_id = ?", accountID).
		Order("likes.created_at desc").
		Limit(200).
		Find(&videos).Error
	if err != nil {
		return nil, err
	}
	return videos, nil
}
