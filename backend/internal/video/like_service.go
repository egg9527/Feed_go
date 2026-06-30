// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"errors"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// LikeService 点赞业务逻辑层，处理点赞、取消点赞等核心业务，
// 优先通过消息队列异步处理，失败时降级为直接数据库操作。
type LikeService struct {
	// repo 点赞数据访问层
	repo *LikeRepository
	// VideoRepo 视频数据访问层，用于校验视频存在性
	VideoRepo *VideoRepository
	// cache Redis 缓存客户端
	cache *rediscache.Client
	// likeMQ 点赞消息队列客户端
	likeMQ *rabbitmq.LikeMQ
	// popularityMQ 热度消息队列客户端
	popularityMQ *rabbitmq.PopularityMQ
}

// NewLikeService 创建并返回一个新的点赞业务逻辑层实例。
//
// 参数:
//   - repo: 点赞数据访问层指针
//   - videoRepo: 视频数据访问层指针
//   - cache: Redis 缓存客户端
//   - likeMQ: 点赞消息队列客户端
//   - popularityMQ: 热度消息队列客户端
//
// 返回值:
//   - *LikeService: 点赞业务逻辑层指针
func NewLikeService(repo *LikeRepository, videoRepo *VideoRepository, cache *rediscache.Client, likeMQ *rabbitmq.LikeMQ, popularityMQ *rabbitmq.PopularityMQ) *LikeService {
	return &LikeService{repo: repo, VideoRepo: videoRepo, cache: cache, likeMQ: likeMQ, popularityMQ: popularityMQ}
}

// isDupKey 判断错误是否为 MySQL 重复键错误（错误码 1062）。
//
// 参数:
//   - err: 待判断的错误
//
// 返回值:
//   - bool: true 表示是重复键错误
func isDupKey(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1062
}

// Like 点赞视频，优先通过消息队列异步处理，失败时降级为直接数据库事务操作。
//
// 参数:
//   - ctx: 上下文对象
//   - like: 点赞实体指针
//
// 返回值:
//   - error: 点赞失败时返回错误信息
func (s *LikeService) Like(ctx context.Context, like *Like) error {
	// 参数校验
	if like == nil {
		return errors.New("like is nil")
	}
	if like.VideoID == 0 || like.AccountID == 0 {
		return errors.New("video_id and account_id are required")
	}

	// 校验视频是否存在
	if s.VideoRepo != nil {
		ok, err := s.VideoRepo.IsExist(ctx, like.VideoID)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("video not found")
		}
	}

	// 检查是否已点赞
	isLiked, err := s.repo.IsLiked(ctx, like.VideoID, like.AccountID)
	if err != nil {
		return err
	}
	if isLiked {
		return errors.New("user has liked this video")
	}

	like.CreatedAt = time.Now()
	mysqlEnqueued := false
	redisEnqueued := false
	// 尝试通过点赞消息队列异步处理
	if s.likeMQ != nil {
		if err := s.likeMQ.Like(ctx, like.AccountID, like.VideoID); err == nil {
			mysqlEnqueued = true
		}
	}
	// 尝试通过热度消息队列异步更新热度
	if s.popularityMQ != nil {
		if err := s.popularityMQ.Update(ctx, like.VideoID, 1); err == nil {
			redisEnqueued = true
		}
	}
	// 两个消息队列都成功则直接返回
	if mysqlEnqueued && redisEnqueued {
		return nil
	}

	// Fallback: 点赞消息队列发布失败时，直接写入 MySQL
	if !mysqlEnqueued {
		err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// 再次校验视频是否存在（事务内）
			if err := tx.Select("id").First(&Video{}, like.VideoID).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errors.New("video not found")
				}
				return err
			}
			// 创建点赞记录
			if err := tx.Create(like).Error; err != nil {
				// 重复键错误表示已点赞
				if isDupKey(err) {
					return errors.New("user has liked this video")
				}
				return err
			}
			// 原子性增加点赞数
			if err := tx.Model(&Video{}).Where("id = ?", like.VideoID).
				UpdateColumn("likes_count", gorm.Expr("likes_count + 1")).Error; err != nil {
				return err
			}
			// 原子性增加热度
			return tx.Model(&Video{}).Where("id = ?", like.VideoID).
				UpdateColumn("popularity", gorm.Expr("popularity + 1")).Error
		})
		if err != nil {
			return err
		}
	}

	// Fallback: 热度消息队列发布失败时，直接更新 Redis 缓存
	if !redisEnqueued {
		UpdatePopularityCache(ctx, s.cache, like.VideoID, 1)
	}
	return nil
}

// Unlike 取消点赞，优先通过消息队列异步处理，失败时降级为直接数据库事务操作。
//
// 参数:
//   - ctx: 上下文对象
//   - like: 点赞实体指针
//
// 返回值:
//   - error: 取消点赞失败时返回错误信息
func (s *LikeService) Unlike(ctx context.Context, like *Like) error {
	// 参数校验
	if like == nil {
		return errors.New("like is nil")
	}
	if like.VideoID == 0 || like.AccountID == 0 {
		return errors.New("video_id and account_id are required")
	}

	// 校验视频是否存在
	if s.VideoRepo != nil {
		ok, err := s.VideoRepo.IsExist(ctx, like.VideoID)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("video not found")
		}
	}

	// 检查是否已点赞
	isLiked, err := s.repo.IsLiked(ctx, like.VideoID, like.AccountID)
	if err != nil {
		return err
	}
	if !isLiked {
		return errors.New("user has not liked this video")
	}

	mysqlEnqueued := false
	redisEnqueued := false
	// 尝试通过点赞消息队列异步处理
	if s.likeMQ != nil {
		if err := s.likeMQ.Unlike(ctx, like.AccountID, like.VideoID); err == nil {
			mysqlEnqueued = true
		}
	}
	// 尝试通过热度消息队列异步更新热度
	if s.popularityMQ != nil {
		if err := s.popularityMQ.Update(ctx, like.VideoID, -1); err == nil {
			redisEnqueued = true
		}
	}
	// 两个消息队列都成功则直接返回
	if mysqlEnqueued && redisEnqueued {
		return nil
	}

	// Fallback: 点赞消息队列发布失败时，直接写入 MySQL
	if !mysqlEnqueued {
		err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// 删除点赞记录
			del := tx.Where("video_id = ? AND account_id = ?", like.VideoID, like.AccountID).Delete(&Like{})
			if del.Error != nil {
				return del.Error
			}
			// 没有删除任何记录表示未点赞
			if del.RowsAffected == 0 {
				return errors.New("user has not liked this video")
			}

			// 原子性减少点赞数，确保不为负数
			if err := tx.Model(&Video{}).Where("id = ?", like.VideoID).
				UpdateColumn("likes_count", gorm.Expr("GREATEST(likes_count - 1, 0)")).Error; err != nil {
				return err
			}
			// 原子性减少热度，确保不为负数
			return tx.Model(&Video{}).Where("id = ?", like.VideoID).
				UpdateColumn("popularity", gorm.Expr("GREATEST(popularity - 1, 0)")).Error
		})
		if err != nil {
			return err
		}
	}

	// Fallback: 热度消息队列发布失败时，直接更新 Redis 缓存
	if !redisEnqueued {
		UpdatePopularityCache(ctx, s.cache, like.VideoID, -1)
	}
	return nil
}

// IsLiked 检查指定用户是否已点赞指定视频。
//
// 参数:
//   - ctx: 上下文对象
//   - videoID: 视频ID
//   - accountID: 用户账号ID
//
// 返回值:
//   - bool: true 表示已点赞，false 表示未点赞
//   - error: 查询失败时返回错误信息
func (s *LikeService) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
	return s.repo.IsLiked(ctx, videoID, accountID)
}

// ListLikedVideos 查询用户点赞过的视频列表。
//
// 参数:
//   - ctx: 上下文对象
//   - accountID: 用户账号ID
//
// 返回值:
//   - []Video: 用户点赞的视频列表
//   - error: 查询失败时返回错误信息
func (s *LikeService) ListLikedVideos(ctx context.Context, accountID uint) ([]Video, error) {
	return s.repo.ListLikedVideos(ctx, accountID)
}
