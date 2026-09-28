package control

import (
	"net/http"
	"runtime/debug"
	"sort"
	"time"

	"github.com/qpubio/qpub-server/internal/application/dto"
	"github.com/qpubio/qpub-server/internal/api/response"
	"github.com/qpubio/qpub-server/internal/application/service/queue/platform"
	"github.com/qpubio/qpub-server/internal/domain/project/stat/realtime"
	"github.com/qpubio/qpub-server/internal/shared/id"
	"github.com/qpubio/qpub-server/internal/shared/pagination"

	"github.com/gin-gonic/gin"
)

// ServerVersion returns the build version when available.
func ServerVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
	}
	return "dev"
}

func (h *Handler) GetServer(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"instance_id": h.instanceID,
		"server_id":   h.serverID,
		"vm_name":     h.vmName,
		"version":     h.version,
		"started_at":  h.startedAt.UTC(),
		"uptime_sec":  int64(time.Since(h.startedAt).Seconds()),
	})
}

func (h *Handler) ListTenants(c *gin.Context) {
	params := pagination.ParseParams(c)
	tenants, total, err := h.tenantService.List(params.Page, params.PerPage)
	if err != nil {
		response.InternalError(c, err.Error())
		return
	}
	out := make([]gin.H, 0, len(tenants))
	for _, t := range tenants {
		pid := t.PublicID
		if pid == "" {
			pid = h.tenantPublicID(t.ID)
		}
		out = append(out, gin.H{
			"id":         pid,
			"status":     t.Status,
			"created_at": t.CreatedAt,
		})
	}
	response.OK(c, gin.H{
		"tenants":    out,
		"pagination": dto.ToPaginationDTO(int(total), params.PerPage, params.Page),
	})
}

func (h *Handler) GetTenantStats(c *gin.Context) {
	tenantID, err := h.resolveTenantID(c)
	if err != nil {
		response.BadRequest(c, "invalid tenant id")
		return
	}
	if _, err := h.tenantService.Get(tenantID); err != nil {
		response.NotFound(c, "tenant not found")
		return
	}
	stats, err := h.tenantStats(tenantID)
	if err != nil {
		response.InternalError(c, err.Error())
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":    h.tenantPublicID(tenantID),
		"instance_id":  h.instanceID,
		"stats":        stats,
		"collected_at": time.Now().UTC(),
	})
}

func (h *Handler) ListConnections(c *gin.Context) {
	tenantID, err := h.resolveTenantID(c)
	if err != nil {
		response.BadRequest(c, "invalid tenant id")
		return
	}
	if tenantID != platform.PlatformProjectID {
		if _, err := h.tenantService.Get(tenantID); err != nil {
			response.NotFound(c, "tenant not found")
			return
		}
	}
	conns, err := h.connectionRepo.FindAllByProjectID(tenantID)
	if err != nil {
		response.InternalError(c, err.Error())
		return
	}
	sort.Slice(conns, func(i, j int) bool {
		return conns[i].ID() < conns[j].ID()
	})

	params := pagination.ParseParams(c)
	total := len(conns)
	offset := (params.Page - 1) * params.PerPage
	if offset > total {
		offset = total
	}
	end := offset + params.PerPage
	if end > total {
		end = total
	}
	page := conns[offset:end]

	out := make([]gin.H, 0, len(page))
	for _, conn := range page {
		item := gin.H{
			"id":            conn.ID(),
			"tenant_id":     h.tenantPublicID(conn.ProjectID()),
			"remote_addr":   conn.RemoteAddr(),
			"user_agent":    conn.UserAgent(),
			"state":         conn.State(),
			"created_at":    conn.CreatedAt(),
			"last_recv_at":  conn.LastRecvAt(),
			"last_sent_at":  conn.LastSentAt(),
			"messages_sent": conn.MessagesSent(),
			"messages_recv": conn.MessagesRecv(),
			"bytes_sent":    conn.BytesSent(),
			"bytes_recv":    conn.BytesRecv(),
		}
		if alias := conn.Alias(); alias != nil {
			item["alias"] = *alias
		}
		out = append(out, item)
	}
	response.OK(c, gin.H{
		"connections": out,
		"pagination":  dto.ToPaginationDTO(total, params.PerPage, params.Page),
	})
}

func (h *Handler) ListChannels(c *gin.Context) {
	tenantID, err := h.resolveTenantID(c)
	if err != nil {
		response.BadRequest(c, "invalid tenant id")
		return
	}
	if tenantID != platform.PlatformProjectID {
		if _, err := h.tenantService.Get(tenantID); err != nil {
			response.NotFound(c, "tenant not found")
			return
		}
	}
	all, err := h.channelRepo.FindAllLocal()
	if err != nil {
		response.InternalError(c, err.Error())
		return
	}
	filtered := make([]gin.H, 0)
	for _, ch := range all {
		if ch.ProjectID() != tenantID {
			continue
		}
		filtered = append(filtered, gin.H{
			"id":                  ch.ID(),
			"name":                ch.RawName(),
			"full_name":           ch.FullName(),
			"tenant_id":           h.tenantPublicID(ch.ProjectID()),
			"instance_id":         ch.InstanceID(),
			"local_subscriptions": ch.LocalSubscriptionCount(),
			"is_active":           ch.IsActive(),
			"created_at":          ch.CreatedAt(),
			"last_activity":       ch.LastActivity(),
		})
	}
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i]["name"].(string) < filtered[j]["name"].(string)
	})

	params := pagination.ParseParams(c)
	total := len(filtered)
	offset := (params.Page - 1) * params.PerPage
	if offset > total {
		offset = total
	}
	end := offset + params.PerPage
	if end > total {
		end = total
	}

	response.OK(c, gin.H{
		"channels":   filtered[offset:end],
		"pagination": dto.ToPaginationDTO(total, params.PerPage, params.Page),
	})
}

func (h *Handler) tenantStats(tenantID id.Int) (map[string]int64, error) {
	if h.realtimeService == nil {
		return map[string]int64{}, nil
	}
	return h.realtimeService.GetSummary(tenantID)
}

func (h *Handler) aggregateMetrics(c *gin.Context) (map[string]int64, int64, error) {
	rollup := map[string]int64{
		string(realtime.KeyConnection):       0,
		string(realtime.KeyChannel):          0,
		string(realtime.KeySubscriber):       0,
		string(realtime.KeyMessageInbound):   0,
		string(realtime.KeyMessageOutbound):  0,
		string(realtime.KeyMessageDropped):   0,
		string(realtime.KeyBandwidthInbound): 0,
		string(realtime.KeyBandwidthOutbound): 0,
	}

	tenants, total, err := h.tenantService.List(1, 100)
	if err != nil {
		return nil, 0, err
	}
	// Paginate through all tenants for rollup (cap pages to avoid unbounded work).
	pages := int((total + 99) / 100)
	if pages > 100 {
		pages = 100
	}
	for page := 2; page <= pages; page++ {
		batch, _, err := h.tenantService.List(page, 100)
		if err != nil {
			return nil, 0, err
		}
		tenants = append(tenants, batch...)
	}

	for _, t := range tenants {
		stats, err := h.tenantStats(t.ID)
		if err != nil {
			continue
		}
		for k, v := range stats {
			rollup[k] += v
		}
	}
	_ = c // reserved for future filters
	return rollup, total, nil
}
