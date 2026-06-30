// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"

	"gorm.io/gorm"
)

// VideoService 视频业务逻辑层，处理视频发布、删除、查询等核心业务，
// 集成了缓存、消息队列和事务性发件箱模式。
type VideoService struct {
	// repo 视频数据访问层
	repo *VideoRepository
	// cache Redis 缓存客户端
	cache *rediscache.Client
	// cacheTTL 缓存过期时间
	cacheTTL time.Duration
	// popularityMQ 热度消息队列客户端
	popularityMQ *rabbitmq.PopularityMQ
}

// NewVideoService 创建并返回一个新的视频业务逻辑层实例。
//
// 参数:
//   - repo: 视频数据访问层指针
//   - cache: Redis 缓存客户端
//   - popularityMQ: 热度消息队列客户端
//
// 返回值:
//   - *VideoService: 视频业务逻辑层指针
func NewVideoService(repo *VideoRepository, cache *rediscache.Client, popularityMQ *rabbitmq.PopularityMQ) *VideoService {
	// 默认缓存过期时间为 5 分钟
	return &VideoService{repo: repo, cache: cache, cacheTTL: 5 * time.Minute, popularityMQ: popularityMQ}
}

// Publish 发布新视频，使用事务确保视频数据、发件箱消息和标签关联的一致性。
//
// 参数:
//   - ctx: 上下文对象
//   - video: 视频实体指针，包含待发布的视频信息
//
// 返回值:
//   - error: 发布失败时返回错误信息
func (vs *VideoService) Publish(ctx context.Context, video *Video) error {
	// 参数校验
	if video == nil {
		return errors.New("video is nil")
	}
	// 去除标题、播放地址和封面地址的首尾空格
	video.Title = strings.TrimSpace(video.Title)
	video.PlayURL = strings.TrimSpace(video.PlayURL)
	video.CoverURL = strings.TrimSpace(video.CoverURL)

	// 必填字段校验
	if video.Title == "" {
		return errors.New("title is required")
	}
	if video.PlayURL == "" {
		return errors.New("play url is required")
	}
	if video.CoverURL == "" {
		return errors.New("cover url is required")
	}

	// 事务保证视频写入库和消息写入本地消息表的一致性
	err := vs.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1. 创建视频记录
		if err := tx.Create(video).Error; err != nil {
			return err
		}

		// 2. 创建发件箱消息，用于后续异步事件处理
		msg := OutboxMsg{
			VideoID:    video.ID,
			EventType:  "video_published",
			Status:     "pending",
			CreateTime: video.CreateTime,
		}

		if err := tx.Create(&msg).Error; err != nil {
			return err
		}

		// 3. 从标题和描述中提取标签，并创建标签关联关系
		tags := ExtractTags(video.Title + " " + video.Description)
		for _, tagName := range tags {
			var tag Tag
			// 标签不存在则创建，存在则查询
			if err := tx.Where("name = ?", tagName).FirstOrCreate(&tag, Tag{Name: tagName}).Error; err != nil {
				return err
			}
			// 创建视频与标签的关联记录
			if err := tx.Create(&VideoTag{VideoID: video.ID, TagID: tag.ID}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	return err

}

// Delete 删除视频，仅允许作者本人删除，并同步删除相关缓存。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 要删除的视频ID
//   - authorID: 操作者的用户ID，用于权限校验
//
// 返回值:
//   - error: 删除失败时返回错误信息，无权限时返回 ErrUnauthorized
func (vs *VideoService) Delete(ctx context.Context, id uint, authorID uint) error {
	// 查询视频信息
	video, err := vs.repo.GetByID(ctx, id)
	if err != nil {
		return err
	}
	// 视频不存在
	if video == nil {
		return errors.New("video not found")
	}
	// 权限校验：仅作者本人可删除
	if video.AuthorID != authorID {
		return apierror.ErrUnauthorized
	}
	// 删除视频记录
	if err := vs.repo.DeleteVideo(ctx, id); err != nil {
		return err
	}
	// 删除视频详情缓存
	if vs.cache != nil {
		cacheKey := vs.cache.Key("video:detail:id=%d", id)
		_ = vs.cache.Del(context.Background(), cacheKey)
	}
	return nil
}

// ListByAuthorID 根据作者ID查询视频列表。
//
// 参数:
//   - ctx: 上下文对象
//   - authorID: 作者ID
//
// 返回值:
//   - []Video: 视频列表，按创建时间倒序
//   - error: 查询失败时返回错误信息
func (vs *VideoService) ListByAuthorID(ctx context.Context, authorID uint) ([]Video, error) {
	videos, err := vs.repo.ListByAuthorID(ctx, int64(authorID))
	if err != nil {
		return nil, err
	}
	return videos, nil
}

// GetDetail 获取视频详情，优先从缓存读取，缓存未命中时使用分布式锁防缓存击穿。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//
// 返回值:
//   - *Video: 视频详情指针
//   - error: 查询失败时返回错误信息
func (vs *VideoService) GetDetail(ctx context.Context, id uint) (*Video, error) {
	// 缓存键
	cacheKey := vs.cache.Key("video:detail:id=%d", id)

	// getCached 从缓存读取视频详情
	getCached := func() (*Video, bool) {
		// 设置短超时，避免缓存操作阻塞主流程
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		b, err := vs.cache.GetBytes(opCtx, cacheKey)
		if err != nil {
			return nil, false
		}
		var cached Video
		if err := json.Unmarshal(b, &cached); err != nil {
			return nil, false
		}
		return &cached, true
	}

	// setCached 将视频详情写入缓存
	setCached := func(video *Video) {
		b, err := json.Marshal(video)
		if err != nil {
			return
		}
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		_ = vs.cache.SetBytes(opCtx, cacheKey, b, vs.cacheTTL)
	}

	// 启用缓存时的处理逻辑
	if vs.cache != nil {
		// 第一次尝试读取缓存
		if v, ok := getCached(); ok {
			return v, nil
		}

		// 第二次尝试读取缓存（双重检查）
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		b, err := vs.cache.GetBytes(opCtx, cacheKey)
		cancel()
		if err == nil {
			var cached Video
			if err := json.Unmarshal(b, &cached); err == nil {
				return &cached, nil
			}
		} else if rediscache.IsMiss(err) {
			// 缓存未命中，尝试获取分布式锁，防止缓存击穿
			lockKey := "lock:" + cacheKey

			lockCtx, lockCancel := context.WithTimeout(ctx, 50*time.Millisecond)
			token, locked, lockErr := vs.cache.Lock(lockCtx, lockKey, 2*time.Second)
			lockCancel()

			if lockErr == nil && locked {
				// 成功获取锁，查询数据库并回填缓存
				defer func() { _ = vs.cache.Unlock(context.Background(), lockKey, token) }()

				// 获取锁后再次检查缓存（避免重复查询）
				if v, ok := getCached(); ok {
					return v, nil
				}

				// 从数据库查询
				video, err := vs.repo.GetByID(ctx, id)
				if err != nil {
					return nil, err
				}
				// 回填缓存
				setCached(video)
				return video, nil
			}

			// 没拿到锁：等待别人回填缓存，最多重试 5 次
			for i := 0; i < 5; i++ {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(20 * time.Millisecond):
				}
				// 每次等待后尝试读取缓存
				if v, ok := getCached(); ok {
					return v, nil
				}
			}
		}
	}

	// 无缓存或缓存降级时，直接查询数据库
	video, err := vs.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	// 回填缓存
	if vs.cache != nil {
		setCached(video)
	}
	return video, nil
}

// UpdateLikesCount 更新视频的点赞总数。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - likesCount: 新的点赞总数
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vs *VideoService) UpdateLikesCount(ctx context.Context, id uint, likesCount int64) error {
	if err := vs.repo.UpdateLikesCount(ctx, id, likesCount); err != nil {
		return err
	}
	return nil
}

// UpdatePopularity 更新视频热度值，优先通过消息队列异步更新，
// 失败时降级为直接更新数据库和缓存。
//
// 参数:
//   - ctx: 上下文对象
//   - id: 视频ID
//   - change: 热度变化量（正数增加，负数减少）
//
// 返回值:
//   - error: 更新失败时返回错误信息
func (vs *VideoService) UpdatePopularity(ctx context.Context, id uint, change int64) error {
	// 1. 先更新数据库
	if err := vs.repo.UpdatePopularity(ctx, id, change); err != nil {
		return err
	}

	// 2. 尝试通过消息队列异步更新热度
	if vs.popularityMQ != nil {
		if err := vs.popularityMQ.Update(ctx, id, change); err == nil {
			return nil
		}
	}

	// 3. 消息队列失败时，直接更新缓存
	if vs.cache != nil {
		// 1) 详情缓存：直接失效（最简单靠谱）
		_ = vs.cache.Del(context.Background(), vs.cache.Key("video:detail:id=%d", id))

		// 2) 热榜：写到"时间窗ZSET"，不要用 detail key
		now := time.Now().UTC().Truncate(time.Minute)
		windowKey := vs.cache.Key("hot:video:1m:%s", now.Format("200601021504"))
		member := strconv.FormatUint(uint64(id), 10)

		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		// 原子性增加热度
		_ = vs.cache.ZincrBy(opCtx, windowKey, member, float64(change))
		// 设置过期时间
		_ = vs.cache.Expire(opCtx, windowKey, 2*time.Hour)
	}
	return nil
}
