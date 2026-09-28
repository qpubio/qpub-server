package control

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/qpubio/qpub-server/internal/application/service/queue/platform"
	"github.com/qpubio/qpub-server/internal/shared/id"

	"github.com/gin-gonic/gin"
)

// tenantPublicID returns the persisted tenant PublicID for wire responses.
// Falls back to HashID only when the tenant row is missing (e.g. platform 0).
func (h *Handler) tenantPublicID(tenantID id.Int) id.Hash {
	if tenantID == platform.PlatformProjectID {
		return id.Hash("0")
	}
	t, err := h.tenantService.Get(tenantID)
	if err != nil || t.PublicID == "" {
		return id.HashID(tenantID)
	}
	return t.PublicID
}

// resolveTenantID resolves :tenantID from the path via stored PublicID lookup.
// "0" is the platform sentinel (no DB row required).
func (h *Handler) resolveTenantID(c *gin.Context) (id.Int, error) {
	s := c.Param("tenantID")
	if s == "" {
		return 0, fmt.Errorf("id required")
	}
	if s == "0" {
		return platform.PlatformProjectID, nil
	}
	t, err := h.tenantService.GetByPublicID(id.Hash(s))
	if err != nil {
		return 0, err
	}
	return t.ID, nil
}

// flexibleTenantID accepts POST /tenants id as hash string or internal int (provisioning).
type flexibleTenantID struct {
	rawInt  *id.Int
	rawHash string
}

func (f *flexibleTenantID) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return fmt.Errorf("id required")
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" {
			return fmt.Errorf("id required")
		}
		f.rawHash = s
		return nil
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid id: %w", err)
	}
	v := id.Int(n)
	f.rawInt = &v
	return nil
}

func (h *Handler) resolveFlexibleTenantID(f flexibleTenantID) (id.Int, error) {
	if f.rawInt != nil {
		return *f.rawInt, nil
	}
	if f.rawHash == "" {
		return 0, fmt.Errorf("id required")
	}
	if f.rawHash == "0" {
		return platform.PlatformProjectID, nil
	}
	// Prefer stored lookup (salt-resilient); fall back to ParseHashID for first-time Ensure.
	if t, err := h.tenantService.GetByPublicID(id.Hash(f.rawHash)); err == nil {
		return t.ID, nil
	}
	n, err := id.ParseHashID(id.Hash(f.rawHash))
	if err != nil {
		return 0, fmt.Errorf("invalid id: %w", err)
	}
	return n, nil
}
