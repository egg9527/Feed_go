package account

// Account 用户账号实体，对应数据库 accounts 表
type Account struct {
	ID           uint   `gorm:"primaryKey" json:"id"`           // 用户唯一标识
	Username     string `gorm:"unique" json:"username"`         // 用户名，唯一索引
	Password     string `json:"-"`                              // 密码哈希，不返回给前端
	Token        string `json:"-"`                              // 当前有效的 access token，用于服务端鉴权校验
	RefreshToken string `json:"-"`                              // refresh token，用于刷新 access token
	AvatarURL    string `gorm:"type:varchar(512)" json:"avatar_url,omitempty"` // 头像 URL
	Bio          string `gorm:"type:varchar(255)" json:"bio,omitempty"`       // 个人简介
}

// CreateAccountRequest 注册账号请求
type CreateAccountRequest struct {
	Username string `json:"username"` // 用户名
	Password string `json:"password"` // 密码（明文，服务端会进行 bcrypt 哈希）
}

// RenameRequest 改名请求
type RenameRequest struct {
	NewUsername string `json:"new_username"` // 新用户名
}

// FindByIDRequest 按 ID 查询用户请求
type FindByIDRequest struct {
	ID uint `json:"id"` // 用户 ID
}

// FindByIDResponse 按 ID 查询用户响应
type FindByIDResponse struct {
	ID        uint   `json:"id"`         // 用户 ID
	Username  string `json:"username"`   // 用户名
	AvatarURL string `json:"avatar_url,omitempty"` // 头像 URL
	Bio       string `json:"bio,omitempty"`       // 个人简介
}

// FindByUsernameRequest 按用户名查询用户请求
type FindByUsernameRequest struct {
	Username string `json:"username"` // 用户名
}

// FindByUsernameResponse 按用户名查询用户响应
type FindByUsernameResponse struct {
	ID       uint   `json:"id"`       // 用户 ID
	Username string `json:"username"` // 用户名
}

// ChangePasswordRequest 修改密码请求
type ChangePasswordRequest struct {
	Username    string `json:"username"`     // 用户名
	OldPassword string `json:"old_password"` // 旧密码
	NewPassword string `json:"new_password"` // 新密码
}

// LoginRequest 登录请求
type LoginRequest struct {
	Username string `json:"username"` // 用户名
	Password string `json:"password"` // 密码（明文）
}

// LoginResponse 登录响应
type LoginResponse struct {
	Token        string `json:"token"`         // access token，15 分钟过期
	RefreshToken string `json:"refresh_token"` // refresh token，7 天有效
	AccountID    uint   `json:"account_id"`    // 用户 ID
	Username     string `json:"username"`      // 用户名
}

// UpdateProfileRequest 更新个人资料请求
type UpdateProfileRequest struct {
	AvatarURL string `json:"avatar_url"` // 头像 URL
	Bio       string `json:"bio"`        // 个人简介
}

// RefreshRequest 刷新 access token 请求
type RefreshRequest struct {
	RefreshToken string `json:"refresh_token"` // refresh token
}

// GetProfileRequest 获取用户主页请求
type GetProfileRequest struct {
	AccountID uint `json:"account_id"` // 用户 ID
}

// GetProfileResponse 用户主页响应，包含聚合统计信息
type GetProfileResponse struct {
	Account       FindByIDResponse `json:"account"`       // 用户基本信息
	VideoCount    int64            `json:"video_count"`   // 发布视频数
	TotalLikes    int64            `json:"total_likes"`   // 获赞总数
	FollowerCount int64            `json:"follower_count"` // 粉丝数
	VloggerCount  int64            `json:"vlogger_count"`  // 关注数
}