package account

import (
	"context"

	"gorm.io/gorm"
)

// AccountRepository 账号数据访问层，封装账号相关的数据库操作
type AccountRepository struct {
	db *gorm.DB
}

// NewAccountRepository 创建 AccountRepository 实例
func NewAccountRepository(db *gorm.DB) *AccountRepository {
	return &AccountRepository{db: db}
}

// CreateAccount 创建新账号
// 将用户记录写入 accounts 表，密码已在 Service 层进行 bcrypt 哈希
func (ar *AccountRepository) CreateAccount(ctx context.Context, account *Account) error {
	if err := ar.db.WithContext(ctx).Create(account).Error; err != nil {
		return err
	}
	return nil
}

// Rename 修改用户名
// 通过用户 ID 更新 username 字段，若记录不存在返回 gorm.ErrRecordNotFound
func (ar *AccountRepository) Rename(ctx context.Context, id uint, newUsername string) error {
	result := ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Update("username", newUsername)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

// RenameWithToken 改名并更新 token（事务）
// 在同一事务中完成用户名更新和 token 更新，保证数据一致性
// 改名后需要生成新的 JWT（因为用户名是 JWT 的一部分），同时更新数据库中的 token 记录
func (ar *AccountRepository) RenameWithToken(ctx context.Context, id uint, newUsername string, token string) error {
	return ar.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&Account{}).Where("id = ?", id).Update("username", newUsername)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		if err := tx.Model(&Account{}).Where("id = ?", id).Update("token", token).Error; err != nil {
			return err
		}
		return nil
	})
}

// ChangePassword 修改密码
// 通过用户 ID 更新 password 字段（新密码已在 Service 层进行 bcrypt 哈希）
func (ar *AccountRepository) ChangePassword(ctx context.Context, id uint, newPassword string) error {
	if err := ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Update("password", newPassword).Error; err != nil {
		return err
	}
	return nil
}

// FindByID 按 ID 查询用户
// 返回完整的 Account 实体（包含敏感字段如 Password、Token）
func (ar *AccountRepository) FindByID(ctx context.Context, id uint) (*Account, error) {
	var account Account
	if err := ar.db.WithContext(ctx).First(&account, id).Error; err != nil {
		return nil, err
	}
	return &account, nil
}

// FindByUsername 按用户名查询用户
// 用户名唯一，返回完整的 Account 实体
func (ar *AccountRepository) FindByUsername(ctx context.Context, username string) (*Account, error) {
	var account Account
	if err := ar.db.WithContext(ctx).Where("username = ?", username).First(&account).Error; err != nil {
		return nil, err
	}
	return &account, nil
}

// Login 登录成功后更新 token
// 将 access token 和 refresh token 写入数据库，便于后续验证和撤销
func (ar *AccountRepository) Login(ctx context.Context, id uint, token, refreshToken string) error {
	if err := ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Updates(map[string]interface{}{"token": token, "refresh_token": refreshToken}).Error; err != nil {
		return err
	}
	return nil
}

// Logout 登出，清空 token
// 将 token 和 refresh_token 字段置为空字符串，实现服务端 token 撤销
func (ar *AccountRepository) Logout(ctx context.Context, id uint) error {
	if err := ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Updates(map[string]interface{}{"token": "", "refresh_token": ""}).Error; err != nil {
		return err
	}
	return nil
}

// UpdateAvatar 更新头像 URL
func (ar *AccountRepository) UpdateAvatar(ctx context.Context, accountID uint, avatarURL string) error {
	return ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", accountID).Update("avatar_url", avatarURL).Error
}

// UpdateToken 更新 access token
// 用于刷新 token 或改名场景，更新数据库中的当前有效 token
func (ar *AccountRepository) UpdateToken(ctx context.Context, id uint, token string) error {
	return ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Update("token", token).Error
}

// UpdateFields 批量更新字段
// 支持灵活更新账号的多个字段（如 bio、avatar_url）
func (ar *AccountRepository) UpdateFields(ctx context.Context, id uint, updates map[string]interface{}) error {
	return ar.db.WithContext(ctx).Model(&Account{}).Where("id = ?", id).Updates(updates).Error
}

// FindAll 查询所有用户
// 用于 refresh token 回源场景：当 Redis 不可用时，遍历所有用户查找匹配的 refresh token
func (ar *AccountRepository) FindAll(ctx context.Context) ([]*Account, error) {
	var accounts []*Account
	if err := ar.db.WithContext(ctx).Find(&accounts).Error; err != nil {
		return nil, err
	}
	return accounts, nil
}