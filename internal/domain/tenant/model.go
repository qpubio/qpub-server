package tenant

import (
	"time"

	"github.com/qpubio/qpub-server/internal/shared/id"

	"gorm.io/gorm"
)

// Tenant is the messaging/queue isolation unit.
type Tenant struct {
	ID        id.Int          `gorm:"primarykey"`
	PublicID  id.Hash         `gorm:"type:char(11);unique;index"`
	Status    LifecycleStatus `gorm:"type:string;not null;default:active"`
	CreatedAt time.Time
	UpdatedAt time.Time
}

func (Tenant) TableName() string {
	return "tenants"
}

// AfterCreate sets the public ID if empty (same pattern as API keys).
func (t *Tenant) AfterCreate(tx *gorm.DB) error {
	if t.PublicID == "" {
		t.PublicID = id.HashID(t.ID)
		return tx.Model(t).Update("public_id", t.PublicID).Error
	}
	return nil
}

// Limits is the enforced rate-limit snapshot for a tenant (set via the control API).
type Limits struct {
	TenantID          id.Int `gorm:"primarykey"`
	InboundPerSecond  int64  `gorm:"not null;default:-1"`
	OutboundPerSecond int64  `gorm:"not null;default:-1"`
	UpdatedAt         time.Time
}

func (Limits) TableName() string {
	return "tenant_limits"
}

const Unlimited int64 = -1
