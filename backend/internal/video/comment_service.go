// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"context"
	"errors"
	"feedsystem_video_go/internal/apierror"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"log"
	"regexp"
	"strings"

	"gorm.io/gorm"
)

// CommentService 评论业务逻辑层，处理评论发布、删除、查询等核心业务，
// 优先通过消息队列异步处理，失败时降级为直接数据库操作，同时支持 @提及通知。
type CommentService struct {
	// repo 评论数据访问层
	repo *CommentRepository
	// VideoRepository 视频数据访问层，用于校验视频存在性
	VideoRepository *VideoRepository
	// cache Redis 缓存客户端
	cache *rediscache.Client
	// commentMQ 评论消息队列客户端
	commentMQ *rabbitmq.CommentMQ
	// popularityMQ 热度消息队列客户端
	popularityMQ *rabbitmq.PopularityMQ
}

// NewCommentService 创建并返回一个新的评论业务逻辑层实例。
//
// 参数:
//   - repo: 评论数据访问层指针
//   - videoRepo: 视频数据访问层指针
//   - cache: Redis 缓存客户端
//   - commentMQ: 评论消息队列客户端
//   - popularityMQ: 热度消息队列客户端
//
// 返回值:
//   - *CommentService: 评论业务逻辑层指针
func NewCommentService(repo *CommentRepository, videoRepo *VideoRepository, cache *rediscache.Client, commentMQ *rabbitmq.CommentMQ, popularityMQ *rabbitmq.PopularityMQ) *CommentService {
	return &CommentService{repo: repo, VideoRepository: videoRepo, cache: cache, commentMQ: commentMQ, popularityMQ: popularityMQ}
}

// Publish 发布评论，优先通过消息队列异步处理，失败时降级为直接数据库事务操作。
// 发布成功后会处理 @提及 通知。
//
// 参数:
//   - ctx: 上下文对象
//   - comment: 评论实体指针
//
// 返回值:
//   - error: 发布失败时返回错误信息
func (s *CommentService) Publish(ctx context.Context, comment *Comment) error {
	// 参数校验
	if comment == nil {
		return errors.New("comment is nil")
	}
	// 去除用户名和内容的首尾空格
	comment.Username = strings.TrimSpace(comment.Username)
	comment.Content = strings.TrimSpace(comment.Content)
	// 必填字段校验
	if comment.VideoID == 0 || comment.AuthorID == 0 {
		return errors.New("video_id and author_id are required")
	}
	if comment.Content == "" {
		return errors.New("content is required")
	}

	// 校验视频是否存在
	exists, err := s.VideoRepository.IsExist(ctx, comment.VideoID)
	if err != nil {
		return err
	}
	if !exists {
		return errors.New("video not found")
	}

	mysqlEnqueued := false
	redisEnqueued := false
	// 尝试通过评论消息队列异步处理
	if s.commentMQ != nil {
		if err := s.commentMQ.Publish(ctx, comment.Username, comment.VideoID, comment.AuthorID, comment.Content); err == nil {
			mysqlEnqueued = true
		}
	}
	// 尝试通过热度消息队列异步更新热度
	if s.popularityMQ != nil {
		if err := s.popularityMQ.Update(ctx, comment.VideoID, 1); err == nil {
			redisEnqueued = true
		}
	}
	// 两个消息队列都成功则处理提及通知并返回
	if mysqlEnqueued && redisEnqueued {
		s.notifyMentions(ctx, comment)
		return nil
	}

	// Fallback: 评论消息队列发布失败时，直接写入 MySQL
	if !mysqlEnqueued {
		if err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// 再次校验视频是否存在（事务内）
			if err := tx.Select("id").First(&Video{}, comment.VideoID).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errors.New("video not found")
				}
				return err
			}
			// 创建评论记录
			if err := tx.Create(comment).Error; err != nil {
				return err
			}
			// 原子性增加热度
			return tx.Model(&Video{}).Where("id = ?", comment.VideoID).
				UpdateColumn("popularity", gorm.Expr("popularity + 1")).Error
		}); err != nil {
			return err
		}
	}

	// Fallback: 热度消息队列发布失败时，直接更新 Redis 缓存
	if !redisEnqueued {
		UpdatePopularityCache(ctx, s.cache, comment.VideoID, 1)
	}
	// 处理 @提及 通知
	s.notifyMentions(ctx, comment)
	return nil
}

// Delete 删除评论，仅允许评论作者本人删除。
// 优先通过消息队列异步处理，失败时直接删除数据库记录。
//
// 参数:
//   - ctx: 上下文对象
//   - commentID: 要删除的评论ID
//   - accountID: 操作者的用户ID，用于权限校验
//
// 返回值:
//   - error: 删除失败时返回错误信息，无权限时返回 ErrUnauthorized
func (s *CommentService) Delete(ctx context.Context, commentID uint, accountID uint) error {
	// 查询评论信息
	comment, err := s.repo.GetByID(ctx, commentID)
	if err != nil {
		return err
	}
	// 评论不存在
	if comment == nil {
		return errors.New("comment not found")
	}
	// 权限校验：仅评论作者本人可删除
	if comment.AuthorID != accountID {
		return apierror.ErrUnauthorized
	}
	// 尝试通过消息队列异步删除
	if s.commentMQ != nil {
		if err := s.commentMQ.Delete(ctx, commentID); err == nil {
			return nil
		}
	}
	// 消息队列失败时直接删除
	return s.repo.DeleteComment(ctx, comment)
}

// GetAll 获取视频的所有评论。
//
// 参数:
//   - ctx: 上下文对象
//   - videoID: 视频ID
//
// 返回值:
//   - []Comment: 评论列表
//   - error: 查询失败时返回错误信息
func (s *CommentService) GetAll(ctx context.Context, videoID uint) ([]Comment, error) {
	// 校验视频是否存在
	exists, err := s.VideoRepository.IsExist(ctx, videoID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errors.New("video not found")
	}
	return s.repo.GetAllComments(ctx, videoID)
}

// mentionRegex 用于从评论内容中提取 @提及 的正则表达式
var mentionRegex = regexp.MustCompile(`@(\w+)`)

// notifyMentions 处理评论中的 @提及，为被提及的用户创建通知。
// 自动去重并排除自我提及。
//
// 参数:
//   - ctx: 上下文对象
//   - comment: 评论实体指针
func (s *CommentService) notifyMentions(ctx context.Context, comment *Comment) {
	// 查找所有 @提及
	matches := mentionRegex.FindAllStringSubmatch(comment.Content, -1)
	if len(matches) == 0 {
		return
	}
	// 使用 map 去重
	seen := make(map[string]bool)
	for _, m := range matches {
		username := m[1]
		// 跳过已处理的用户和自我提及
		if seen[username] || username == comment.Username {
			continue
		}
		seen[username] = true
		var accID uint
		// 根据用户名查询用户ID
		if err := s.repo.db.WithContext(ctx).Table("accounts").Where("username = ?", username).Select("id").Scan(&accID).Error; err != nil || accID == 0 {
			// 用户不存在则跳过
			continue
		}
		// 构造通知对象
		notif := struct {
			RecipientID uint
			SenderID    uint
			Type        string
			TargetID    uint
			Content     string
		}{
			RecipientID: accID,
			SenderID:    comment.AuthorID,
			Type:        "mention",
			TargetID:    comment.VideoID,
			Content:     comment.Username + " 在评论中提到了你",
		}
		// 创建通知记录，失败仅记录日志
		if err := s.repo.db.WithContext(ctx).Table("notifications").Create(&notif).Error; err != nil {
			log.Printf("create mention notification failed: %v", err)
		}
	}
}
