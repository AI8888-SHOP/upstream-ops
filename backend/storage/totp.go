package storage

import (
	"errors"
	"time"

	"gorm.io/gorm"
)

// GatewayAdminTOTP 保存管理员两步验证状态。
//
// SecretCipher 用 APP_SECRET 派生的 AES-GCM 加密保存，明文密钥只在与
// Authenticator 绑定时短暂出现在内存与响应里。RecoveryCodesJSON 存的是
// 用 HMAC 计算后的哈希，恢复码使用后即被删除。
type GatewayAdminTOTP struct {
	ID                uint       `gorm:"primaryKey" json:"id"`
	Username          string     `gorm:"size:128;not null;uniqueIndex" json:"username"`
	SecretCipher      string     `gorm:"type:text" json:"-"`
	Enabled           bool       `gorm:"not null;default:false" json:"enabled"`
	RecoveryCodesJSON string     `gorm:"type:text" json:"-"`
	RecoveryRemaining int        `gorm:"not null;default:0" json:"recovery_remaining"`
	LastStep          int64      `gorm:"not null;default:0" json:"-"`
	ConfirmedAt       *time.Time `json:"confirmed_at,omitempty"`
	LastUsedAt        *time.Time `json:"last_used_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

func (GatewayAdminTOTP) TableName() string { return "gateway_admin_totp" }

// AdminTOTPs 管理员两步验证仓储。
type AdminTOTPs struct{ db *gorm.DB }

func NewAdminTOTPs(db *gorm.DB) *AdminTOTPs { return &AdminTOTPs{db: db} }

// Find 读取指定账号的两步验证记录；未绑定返回 (nil, nil)。
func (r *AdminTOTPs) Find(username string) (*GatewayAdminTOTP, error) {
	var row GatewayAdminTOTP
	err := r.db.Where("username = ?", username).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// Save 写入（新建或覆盖）记录。
func (r *AdminTOTPs) Save(row *GatewayAdminTOTP) error {
	if row == nil {
		return errors.New("totp row is nil")
	}
	if row.ID == 0 {
		var existing GatewayAdminTOTP
		err := r.db.Where("username = ?", row.Username).First(&existing).Error
		switch {
		case err == nil:
			row.ID = existing.ID
			row.CreatedAt = existing.CreatedAt
			return r.db.Save(row).Error
		case errors.Is(err, gorm.ErrRecordNotFound):
			return r.db.Create(row).Error
		default:
			return err
		}
	}
	return r.db.Save(row).Error
}

// Delete 移除记录（解绑两步验证）。
func (r *AdminTOTPs) Delete(username string) error {
	return r.db.Where("username = ?", username).Delete(&GatewayAdminTOTP{}).Error
}
