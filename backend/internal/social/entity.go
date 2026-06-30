// Package social 提供社交（关注）相关的核心数据结构定义。
//
// 本包定义了关注关系实体、请求/响应结构体等数据模型，
// 是社交模块的数据基础，被 repository、service、handler 等层共同使用。
package social

import "feedsystem_video_go/internal/account"

// Social 表示粉丝与博主之间的关注关系实体。
//
// 该结构体对应数据库中的 social 表，
// 记录了谁（FollowerID）关注了哪个博主（VloggerID）。
// 联合唯一索引确保同一用户不能重复关注同一博主。
type Social struct {
	// ID 关注关系的唯一标识（主键）
	ID uint `gorm:"primaryKey"`
	// FollowerID 粉丝用户ID（关注者）
	FollowerID uint `gorm:"not null;index:idx_social_follower;uniqueIndex:idx_social_follower_vlogger"`
	// VloggerID 博主用户ID（被关注者）
	VloggerID uint `gorm:"not null;index:idx_social_vlogger;uniqueIndex:idx_social_follower_vlogger"`
}

// FollowRequest 表示关注操作的请求参数。
//
// 用于接收前端发起关注请求时的 JSON 入参，
// 只需传入要关注的博主 ID。
type FollowRequest struct {
	// VloggerID 要关注的博主用户ID
	VloggerID uint `json:"vlogger_id"`
}

// UnfollowRequest 表示取消关注操作的请求参数。
//
// 用于接收前端发起取消关注请求时的 JSON 入参，
// 只需传入要取消关注的博主 ID。
type UnfollowRequest struct {
	// VloggerID 要取消关注的博主用户ID
	VloggerID uint `json:"vlogger_id"`
}

// GetAllFollowersRequest 表示获取粉丝列表的请求参数。
//
// 用于接收前端查询某个博主的粉丝列表时的 JSON 入参。
type GetAllFollowersRequest struct {
	// VloggerID 要查询粉丝的博主用户ID
	VloggerID uint `json:"vlogger_id"`
}

// GetAllFollowersResponse 表示获取粉丝列表的响应数据。
//
// 包含粉丝列表和粉丝总数，用于返回给前端展示。
type GetAllFollowersResponse struct {
	// Followers 粉丝账号列表
	Followers []*account.Account `json:"followers"`
	// FollowerCount 粉丝总数
	FollowerCount int64 `json:"follower_count"`
}

// GetAllVloggersResponse 表示获取关注列表的响应数据。
//
// 包含关注的博主列表和关注总数，用于返回给前端展示。
type GetAllVloggersResponse struct {
	// Vloggers 关注的博主账号列表
	Vloggers []*account.Account `json:"vloggers"`
	// VloggerCount 关注的博主总数
	VloggerCount int64 `json:"vlogger_count"`
}

// SocialCounts 表示社交关系统计数据。
//
// 包含粉丝数和关注数，用于返回用户的社交数据统计。
type SocialCounts struct {
	// FollowerCount 粉丝数量
	FollowerCount int64 `json:"follower_count"`
	// VloggerCount 关注的博主数量
	VloggerCount int64 `json:"vlogger_count"`
}

// GetAllVloggersRequest 表示获取关注列表的请求参数。
//
// 用于接收前端查询某个用户关注的博主列表时的 JSON 入参。
type GetAllVloggersRequest struct {
	// FollowerID 要查询关注列表的用户ID
	FollowerID uint `json:"follower_id"`
}
