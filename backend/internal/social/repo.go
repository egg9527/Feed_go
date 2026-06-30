// Package social 提供社交（关注）相关的数据访问层实现。
//
// 本文件实现了 SocialRepository，负责与数据库交互，
// 封装了关注关系的增删查改等持久化操作。
package social

import (
	"context"
	"feedsystem_video_go/internal/account"

	"gorm.io/gorm"
)

// SocialRepository 是社交关系的数据访问仓库。
//
// 该结构体封装了所有与社交关系相关的数据库操作，
// 通过 gorm.DB 进行数据库交互。
type SocialRepository struct {
	// db 数据库连接实例
	db *gorm.DB
}

// NewSocialRepository 创建并返回一个新的 SocialRepository 实例。
//
// 参数:
//   - db: gorm 数据库连接实例
//
// 返回值:
//   - *SocialRepository: 初始化后的社交关系仓库指针
func NewSocialRepository(db *gorm.DB) *SocialRepository {
	return &SocialRepository{db: db}
}

// Follow 创建一条关注关系记录。
//
// 将粉丝与博主的关注关系持久化到数据库中。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *SocialRepository) Follow(ctx context.Context, social *Social) error {
	return r.db.WithContext(ctx).Create(social).Error
}

// Unfollow 删除一条关注关系记录。
//
// 根据粉丝ID和博主ID删除对应的关注关系。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *SocialRepository) Unfollow(ctx context.Context, social *Social) error {
	return r.db.WithContext(ctx).
		Where("follower_id = ? AND vlogger_id = ?", social.FollowerID, social.VloggerID).
		Delete(&Social{}).Error
}

// GetAllFollowers 查询指定博主的所有粉丝账号列表（最多 200 条）。
//
// 先从 social 表中查询所有关注该博主的关系记录，
// 提取粉丝 ID 列表，再从 account 表中查询对应的账号信息。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - VloggerID: 博主用户ID
//
// 返回值:
//   - []*account.Account: 粉丝账号列表
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *SocialRepository) GetAllFollowers(ctx context.Context, VloggerID uint) ([]*account.Account, error) {
	// 第一步：查询关注该博主的所有关系记录（限制 200 条）
	var relations []Social
	if err := r.db.WithContext(ctx).
		Model(&Social{}).
		Where("vlogger_id = ?", VloggerID).
		Limit(200).
		Find(&relations).Error; err != nil {
		return nil, err
	}

	// 第二步：从关系记录中提取所有粉丝 ID
	followerIDs := make([]uint, 0, len(relations))
	for _, rel := range relations {
		followerIDs = append(followerIDs, rel.FollowerID)
	}
	// 若没有粉丝，直接返回空列表
	if len(followerIDs) == 0 {
		return []*account.Account{}, nil
	}

	// 第三步：根据粉丝 ID 列表查询对应的账号信息
	var followers []*account.Account
	if err := r.db.WithContext(ctx).
		Model(&account.Account{}).
		Where("id IN ?", followerIDs).
		Find(&followers).Error; err != nil {
		return nil, err
	}
	return followers, nil
}

// GetAllVloggers 查询指定用户关注的所有博主账号列表（最多 200 条）。
//
// 先从 social 表中查询该用户的所有关注关系记录，
// 提取博主 ID 列表，再从 account 表中查询对应的账号信息。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - FollowerID: 粉丝用户ID
//
// 返回值:
//   - []*account.Account: 关注的博主账号列表
//   - error: 操作成功返回 nil，失败返回对应的错误信息
func (r *SocialRepository) GetAllVloggers(ctx context.Context, FollowerID uint) ([]*account.Account, error) {
	// 第一步：查询该用户关注的所有关系记录（限制 200 条）
	var relations []Social
	if err := r.db.WithContext(ctx).
		Model(&Social{}).
		Where("follower_id = ?", FollowerID).
		Limit(200).
		Find(&relations).Error; err != nil {
		return nil, err
	}

	// 第二步：从关系记录中提取所有博主 ID
	vloggerIDs := make([]uint, 0, len(relations))
	for _, rel := range relations {
		vloggerIDs = append(vloggerIDs, rel.VloggerID)
	}
	// 若没有关注任何人，直接返回空列表
	if len(vloggerIDs) == 0 {
		return []*account.Account{}, nil
	}

	// 第三步：根据博主 ID 列表查询对应的账号信息
	var vloggers []*account.Account
	if err := r.db.WithContext(ctx).
		Model(&account.Account{}).
		Where("id IN ?", vloggerIDs).
		Find(&vloggers).Error; err != nil {
		return nil, err
	}
	return vloggers, nil
}

// IsFollowed 检查指定的关注关系是否存在。
//
// 根据粉丝ID和博主ID查询是否存在关注记录。
//
// 参数:
//   - ctx: 上下文，用于控制请求生命周期和传递链路信息
//   - social: 关注关系实体指针，包含粉丝ID和博主ID
//
// 返回值:
//   - bool: 已关注返回 true，未关注返回 false
//   - error: 查询出错时返回对应的错误信息
func (r *SocialRepository) IsFollowed(ctx context.Context, social *Social) (bool, error) {
	var count int64
	if err := r.db.WithContext(ctx).
		Model(&Social{}).
		Where("follower_id = ? AND vlogger_id = ?", social.FollowerID, social.VloggerID).
		Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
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
func (r *SocialRepository) CountFollowers(ctx context.Context, vloggerID uint) (int64, error) {
	var count int64
	if err := r.db.WithContext(ctx).Model(&Social{}).Where("vlogger_id = ?", vloggerID).Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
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
func (r *SocialRepository) CountVloggers(ctx context.Context, followerID uint) (int64, error) {
	var count int64
	if err := r.db.WithContext(ctx).Model(&Social{}).Where("follower_id = ?", followerID).Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
}
