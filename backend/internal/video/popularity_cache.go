// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"strconv"
	"time"

	rediscache "feedsystem_video_go/internal/middleware/redis"
)

// UpdatePopularityCache 更新视频热度缓存，同时更新详情缓存和热榜时间窗缓存。
//
// 参数:
//   - ctx: 上下文对象
//   - cache: Redis 缓存客户端
//   - id: 视频ID
//   - change: 热度变化量（正数增加，负数减少）
func UpdatePopularityCache(ctx context.Context, cache *rediscache.Client, id uint, change int64) {
	// 参数校验，无效参数直接返回
	if cache == nil || id == 0 || change == 0 {
		return
	}

	// 失效详情缓存和实体缓存
	_ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))
	_ = cache.Del(context.Background(), cache.Key("video:entity:%d", id))

	// 更新热榜时间窗 ZSET（按分钟粒度）
	now := time.Now().UTC().Truncate(time.Minute)
	windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
	member := strconv.FormatUint(uint64(id), 10)

	// 设置短超时，避免缓存操作阻塞主流程
	opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	// 原子性增加热度分值
	_ = cache.ZincrBy(opCtx, windowKey, member, float64(change))
	// 设置过期时间为 2 小时
	_ = cache.Expire(opCtx, windowKey, 2*time.Hour)
}
