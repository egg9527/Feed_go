// Package social 提供社交（关注）相关的业务逻辑层实现。
//
// 本文件实现了 SocialService，封装了关注/取关等核心业务逻辑，
// 包括用户校验、重复关注判断、数据库操作、缓存失效和消息队列通知等。
package social

import (
	"context"
	"errors"
	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"log"
)

// SocialService 是社交关系的业务逻辑服务层。
//
// 该结构体封装了所有社交相关的核心业务逻辑，
// 协调 repository 层进行数据持久化，
// 并通过消息队列进行异步通知，
// 同时管理 Redis 缓存的失效。
type SocialService struct {
	// repo 社交关系数据仓库
	repo *SocialRepository
	// accountrepo 账号数据仓库，用于校验用户是否存在
	accountrepo *account.AccountRepository
	// socialMQ 社交消息队列生产者，用于发布关注/取关事件通知
	socialMQ *rabbitmq.SocialMQ
	// cache Redis 缓存客户端，用于管理缓存失效
	cache *rediscache.Client
}

// NewSocialService 创建并返回一个新的 SocialService 实例。
//
// 参数:
//   - repo: 社交关系数据仓库指针
//   - accountrepo: 账号数据仓库指针
//   - socialMQ: 社交消息队列生产者指针（可为 nil）
//   - cache: Redis 缓存客户端指针（可为 nil）
//
// 返回值:
//   - *SocialService: 初始化后的社交服务指针
func NewSocialService(repo *SocialRepository, accountrepo *account.AccountRepository, socialMQ *rabbitmq.SocialMQ, cache *rediscache.Client) *SocialService {
	return &SocialService{repo: repo, accountrepo: accountrepo, socialMQ: socialMQ, cache: cache}
}

// Follow 执行关注操作。
//
// 业务流程：
//  1. 校验粉丝和博主账号是否存在
//  2. 校验不能关注自己
//  3. 校验是否已关注（避免重复关注）
//  4. 写入数据库持久化
//  5. 失效该用户的关注列表缓存
//  6. 发送关注事件到消息队列（失败只记日志不影响主流程）
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (s *SocialService) Follow(ctx context.Context, social *Social) error {
	// 校验粉丝账号是否存在
	_, err := s.accountrepo.FindByID(ctx, social.FollowerID)
	if err != nil {
		return err
	}
	// 校验博主账号是否存在
	_, err = s.accountrepo.FindByID(ctx, social.VloggerID)
	if err != nil {
		return err
	}
	// 校验不能关注自己
	if social.FollowerID == social.VloggerID {
		return errors.New("can not follow self")
	}
	// 校验是否已关注
	isFollowed, err := s.repo.IsFollowed(ctx, social)
	if err != nil {
		return err
	}
	if isFollowed {
		return errors.New("already followed")
	}

	// 先写 DB，确保数据持久化
	if err := s.repo.Follow(ctx, social); err != nil {
		return err
	}

	// DB 成功后，失效该用户的关注列表缓存
	s.invalidateFollowingFeedCache(context.Background(), social.FollowerID)

	// 最后发 MQ（用于通知），失败只记日志不影响业务
	if s.socialMQ != nil {
		if err := s.socialMQ.Follow(ctx, social.FollowerID, social.VloggerID); err != nil {
			log.Printf("social MQ Follow 发布失败: %v", err)
		}
	}
	return nil
}

// Unfollow 执行取消关注操作。
//
// 业务流程：
//  1. 校验粉丝和博主账号是否存在
//  2. 校验是否已关注（未关注不能取关）
//  3. 从数据库删除关注记录
//  4. 失效该用户的关注列表缓存
//  5. 发送取关事件到消息队列（失败只记日志不影响主流程）
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (s *SocialService) Unfollow(ctx context.Context, social *Social) error {
	// 校验粉丝账号是否存在
	_, err := s.accountrepo.FindByID(ctx, social.FollowerID)
	if err != nil {
		return err
	}
	// 校验博主账号是否存在
	_, err = s.accountrepo.FindByID(ctx, social.VloggerID)
	if err != nil {
		return err
	}
	// 校验是否已关注
	isFollowed, err := s.repo.IsFollowed(ctx, social)
	if err != nil {
		return err
	}
	if !isFollowed {
		return errors.New("not followed")
	}

	// 先写 DB
	if err := s.repo.Unfollow(ctx, social); err != nil {
		return err
	}

	// 失效缓存
	s.invalidateFollowingFeedCache(context.Background(), social.FollowerID)

	// 最后发 MQ
	if s.socialMQ != nil {
		if err := s.socialMQ.UnFollow(ctx, social.FollowerID, social.VloggerID); err != nil {
			log.Printf("social MQ UnFollow 发布失败: %v", err)
		}
	}
	return nil
}

// invalidateFollowingFeedCache 失效指定用户的关注流缓存。
//
// 根据用户 ID 匹配并删除对应的关注流相关的缓存键，
// 确保关注/取关后用户重新拉取的流数据是最新的。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - accountID: 用户账号ID
func (s *SocialService) invalidateFollowingFeedCache(ctx context.Context, accountID uint) {
	// 缓存客户端为空时直接跳过
	if s.cache == nil {
		return
	}
	// 按模式匹配删除该用户的所有关注流缓存
	pattern := s.cache.Key("feed:listByFollowing:*:accountID=%d:*", accountID)
	if err := s.cache.DelByPattern(ctx, pattern); err != nil {
		log.Printf("失效 Following 缓存失败: accountID=%d, err=%v", accountID, err)
	}
}

// GetAllFollowers 获取指定博主的所有粉丝列表。
//
// 先校验博主账号是否存在，再查询粉丝列表。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - VloggerID: 博主用户ID
//
// 返回值:
//   - []*account.Account: 粉丝账号列表
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (s *SocialService) GetAllFollowers(ctx context.Context, VloggerID uint) ([]*account.Account, error) {
	// 校验博主账号是否存在
	_, err := s.accountrepo.FindByID(ctx, VloggerID)
	if err != nil {
		return nil, err
	}
	return s.repo.GetAllFollowers(ctx, VloggerID)
}

// GetAllVloggers 获取指定用户关注的所有博主列表。
//
// 先校验用户账号是否存在，再查询关注的博主列表。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - FollowerID: 粉丝用户ID
//
// 返回值:
//   - []*account.Account: 关注的博主账号列表
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (s *SocialService) GetAllVloggers(ctx context.Context, FollowerID uint) ([]*account.Account, error) {
	// 校验用户账号是否存在
	_, err := s.accountrepo.FindByID(ctx, FollowerID)
	if err != nil {
		return nil, err
	}
	return s.repo.GetAllVloggers(ctx, FollowerID)
}

// CountFollowers 统计指定博主的粉丝数量。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - vloggerID: 博主用户ID
//
// 返回值:
//   - int64: 粉丝总数
//   - error: 查询出错时返回对应的错误信息
func (s *SocialService) CountFollowers(ctx context.Context, vloggerID uint) (int64, error) {
	return s.repo.CountFollowers(ctx, vloggerID)
}

// CountVloggers 统计指定用户关注的博主数量。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - followerID: 粉丝用户ID
//
// 返回值:
//   - int64: 关注的博主总数
//   - error: 查询出错时返回对应的错误信息
func (s *SocialService) CountVloggers(ctx context.Context, followerID uint) (int64, error) {
	return s.repo.CountVloggers(ctx, followerID)
}

// IsFollowed 检查指定的关注关系是否存在。
//
// 先校验粉丝和博主账号是否存在，再查询关注关系。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - bool: 已关注返回 true，未关注返回 false
//   - error: 查询出错时返回对应的错误信息
func (s *SocialService) IsFollowed(ctx context.Context, social *Social) (bool, error) {
	// 校验粉丝账号是否存在
	_, err := s.accountrepo.FindByID(ctx, social.FollowerID)
	if err != nil {
		return false, err
	}
	// 校验博主账号是否存在
	_, err = s.accountrepo.FindByID(ctx, social.VloggerID)
	if err != nil {
		return false, err
	}
	return s.repo.IsFollowed(ctx, social)
}
