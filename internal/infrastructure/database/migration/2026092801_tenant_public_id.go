package migration

import (
	"github.com/go-gormigrate/gormigrate/v2"
	"github.com/qpubio/qpub-server/internal/domain/tenant"
	"github.com/qpubio/qpub-server/internal/shared/id"
	"gorm.io/gorm"
)

func init() {
	registerMigration(&gormigrate.Migration{
		ID: "2026092801_tenant_public_id",
		Migrate: func(tx *gorm.DB) error {
			if err := tx.Exec(`
				ALTER TABLE tenants ADD COLUMN IF NOT EXISTS public_id CHAR(11)
			`).Error; err != nil {
				return err
			}

			var rows []tenant.Tenant
			if err := tx.Where("public_id IS NULL OR public_id = ''").Find(&rows).Error; err != nil {
				return err
			}
			for i := range rows {
				if rows[i].PublicID != "" {
					continue
				}
				rows[i].PublicID = id.HashID(rows[i].ID)
				if err := tx.Model(&rows[i]).Update("public_id", rows[i].PublicID).Error; err != nil {
					return err
				}
			}

			if err := tx.Exec(`
				ALTER TABLE tenants ALTER COLUMN public_id SET NOT NULL
			`).Error; err != nil {
				return err
			}
			return tx.Exec(`
				CREATE UNIQUE INDEX IF NOT EXISTS uq_tenants_public_id ON tenants (public_id)
			`).Error
		},
		Rollback: func(tx *gorm.DB) error {
			if err := tx.Exec(`DROP INDEX IF EXISTS uq_tenants_public_id`).Error; err != nil {
				return err
			}
			return tx.Exec(`ALTER TABLE tenants DROP COLUMN IF EXISTS public_id`).Error
		},
	})
}
