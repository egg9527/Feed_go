package feed

import "time"

// FeedAuthor Feed 流中展示的作者信息
type FeedAuthor struct {
	ID       uint   `json:"id"`       // 作者账号 ID
	Username string `json:"username"` // 作者用户名
}

// FeedVideoItem Feed 流中展示的视频项，是前端渲染的核心数据结构
type FeedVideoItem struct {
	ID          uint       `json:"id"`           // 视频 ID
	Author      FeedAuthor `json:"author"`       // 作者信息
	Title       string     `json:"title"`        // 视频标题
	Description string     `json:"description,omitempty"` // 视频描述
	PlayURL     string     `json:"play_url"`     // 视频播放 URL
	CoverURL    string     `json:"cover_url"`    // 封面图片 URL
	CreateTime  int64      `json:"create_time"`  // 创建时间（秒级时间戳）
	LikesCount  int64      `json:"likes_count"`  // 点赞数
	IsLiked     bool       `json:"is_liked"`     // 当前用户是否已点赞
}

// ListLatestRequest 获取最新视频列表请求（推荐流）
type ListLatestRequest struct {
	Limit      int   `json:"limit"`       // 每页数量，默认 10，最大 50
	LatestTime int64 `json:"latest_time"` // 游标：上一页最后一条视频的创建时间（毫秒级），第一页传 0
}

// ListLatestResponse 获取最新视频列表响应
type ListLatestResponse struct {
	VideoList []FeedVideoItem `json:"video_list"` // 视频列表
	NextTime  int64           `json:"next_time"`  // 下一页游标：当前页最后一条视频的创建时间（毫秒级）
	HasMore   bool            `json:"has_more"`   // 是否还有更多数据
}

// ListLikesCountRequest 按点赞数排行请求（点赞榜）
type ListLikesCountRequest struct {
	Limit            int    `json:"limit"`             // 每页数量，默认 10，最大 50
	LikesCountBefore *int64 `json:"likes_count_before,omitempty"` // 复合游标：上一页最后一条的点赞数
	IDBefore         *uint  `json:"id_before,omitempty"`         // 复合游标：上一页最后一条的视频 ID
}

// LikesCountCursor 点赞数排行的复合游标
// 使用 (likes_count, id) 双字段作为游标，保证排序稳定性（避免点赞数相同时的排序抖动）
type LikesCountCursor struct {
	LikesCount int64 // 点赞数
	ID         uint  // 视频 ID
}

// ListLikesCountResponse 按点赞数排行响应
type ListLikesCountResponse struct {
	VideoList            []FeedVideoItem `json:"video_list"`             // 视频列表
	NextLikesCountBefore *int64          `json:"next_likes_count_before,omitempty"` // 下一页游标：点赞数
	NextIDBefore         *uint           `json:"next_id_before,omitempty"`         // 下一页游标：视频 ID
	HasMore              bool            `json:"has_more"`              // 是否还有更多数据
}

// ListByFollowingRequest 关注流请求
type ListByFollowingRequest struct {
	Limit      int   `json:"limit"`       // 每页数量，默认 10，最大 50
	LatestTime int64 `json:"latest_time"` // 游标：上一页最后一条视频的创建时间（秒级），第一页传 0
}

// ListByFollowingResponse 关注流响应
type ListByFollowingResponse struct {
	VideoList []FeedVideoItem `json:"video_list"` // 视频列表
	NextTime  int64           `json:"next_time"`  // 下一页游标：创建时间（秒级）
	HasMore   bool            `json:"has_more"`   // 是否还有更多数据
}

// ListByPopularityRequest 热榜请求（热度排行）
type ListByPopularityRequest struct {
	Limit          int   `json:"limit"`           // 每页数量，默认 10，最大 50
	AsOf           int64 `json:"as_of"`           // 快照时间戳（服务器返回的分钟级时间戳），第一页传 0
	Offset         int   `json:"offset"`          // 分页偏移量，第一页传 0
	LatestIDBefore *uint `json:"latest_id_before,omitempty"` // DB 降级时使用的游标

	// DB fallback 用（可选），当 Redis 不可用时使用复合游标分页
	LatestPopularity int64     `json:"latest_popularity"` // 上一页最后一条的热度值
	LatestBefore     time.Time `json:"latest_before"`     // 上一页最后一条的创建时间
}

// ListByPopularityResponse 热榜响应
type ListByPopularityResponse struct {
	VideoList  []FeedVideoItem `json:"video_list"`           // 视频列表
	AsOf       int64           `json:"as_of"`                // 快照时间戳（分钟级），下一页需携带
	NextOffset int             `json:"next_offset"`          // 下一页偏移量
	HasMore    bool            `json:"has_more"`             // 是否还有更多数据

	// DB fallback 用的游标，当 Redis 不可用时返回
	NextLatestPopularity *int64     `json:"next_latest_popularity,omitempty"`
	NextLatestBefore     *time.Time `json:"next_latest_before,omitempty"`
	NextLatestIDBefore   *uint      `json:"next_latest_id_before,omitempty"`
}