package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

const controlToken = "bench-control-token"

func controlURL(path string) string {
	return "http://127.0.0.1:8091" + path
}

func controlDo(t *testing.T, method, path string, in any) (int, []byte) {
	t.Helper()
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, controlURL(path), body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+controlToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b
}

func mustStatus(t *testing.T, got int, body []byte, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("status %d, want %d: %s", got, want, body)
	}
}

type tenantResp struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
}

type limitsResp struct {
	TenantID          string `json:"tenant_id"`
	InboundPerSecond  int64  `json:"inbound_per_second"`
	OutboundPerSecond int64  `json:"outbound_per_second"`
	UpdatedAt         string `json:"updated_at"`
}

type keyResp struct {
	ID         string              `json:"id"`
	ProjectID  string              `json:"project_id"`
	Name       string              `json:"name"`
	SecretKey  string              `json:"secret_key"`
	Permission map[string][]string `json:"permission"`
	Status     string              `json:"status"`
	ExpiresAt  *string             `json:"expires_at"`
	CreatedAt  string              `json:"created_at"`
}

func parseTime(t *testing.T, s string) {
	t.Helper()
	if _, err := time.Parse(time.RFC3339Nano, s); err != nil {
		t.Fatalf("time %q: %v", s, err)
	}
}

// provisioned is a tenant and a wildcard key, the same shape the bench harness creates.
type provisioned struct {
	publicID string
	keyID    string
	secret   string
	basic    string
}

func provisionTenant(t *testing.T, id int) provisioned {
	t.Helper()
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": id})
	mustStatus(t, status, body, http.StatusCreated)
	var created tenantResp
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" {
		t.Fatalf("empty public id: %s", body)
	}
	limits := map[string]any{"inbound_per_second": -1, "outbound_per_second": -1}
	status, body = controlDo(t, http.MethodPut, "/control/v1/tenants/"+created.ID+"/limits", limits)
	mustStatus(t, status, body, http.StatusOK)
	status, body = controlDo(t, http.MethodPost, "/control/v1/tenants/"+created.ID+"/keys", map[string]any{
		"name":       "bench",
		"permission": map[string][]string{"*": {"*"}},
	})
	mustStatus(t, status, body, http.StatusCreated)
	var key keyResp
	if err := json.Unmarshal(body, &key); err != nil {
		t.Fatal(err)
	}
	if key.ID == "" || key.SecretKey == "" {
		t.Fatalf("key response: %s", body)
	}
	token := key.ID + ":" + key.SecretKey
	return provisioned{
		publicID: created.ID,
		keyID:    key.ID,
		secret:   key.SecretKey,
		basic:    "Basic " + b64(token),
	}
}

func TestControlProvision(t *testing.T) {
	const internalID = 42001
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": internalID})
	mustStatus(t, status, body, http.StatusCreated)
	var created tenantResp
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.ID == fmt.Sprint(internalID) {
		t.Fatalf("public id = %q", created.ID)
	}
	parseTime(t, created.CreatedAt)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+created.ID, nil)
	mustStatus(t, status, body, http.StatusOK)
	var got tenantResp
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != created.ID || got.Status != "active" {
		t.Fatalf("get tenant: %+v", got)
	}
	parseTime(t, got.CreatedAt)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+created.ID+"/limits", nil)
	mustStatus(t, status, body, http.StatusOK)
	var defaults limitsResp
	if err := json.Unmarshal(body, &defaults); err != nil {
		t.Fatal(err)
	}
	if defaults.TenantID != created.ID || defaults.InboundPerSecond != -1 || defaults.OutboundPerSecond != -1 {
		t.Fatalf("default limits: %+v", defaults)
	}

	status, body = controlDo(t, http.MethodPut, "/control/v1/tenants/"+created.ID+"/limits", map[string]any{
		"inbound_per_second":  5,
		"outbound_per_second": 7,
	})
	mustStatus(t, status, body, http.StatusOK)
	var put limitsResp
	if err := json.Unmarshal(body, &put); err != nil {
		t.Fatal(err)
	}
	if put.TenantID != created.ID || put.InboundPerSecond != 5 || put.OutboundPerSecond != 7 {
		t.Fatalf("put limits: %+v", put)
	}
	parseTime(t, put.UpdatedAt)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+created.ID+"/limits", nil)
	mustStatus(t, status, body, http.StatusOK)
	var limits limitsResp
	if err := json.Unmarshal(body, &limits); err != nil {
		t.Fatal(err)
	}
	if limits.InboundPerSecond != 5 || limits.OutboundPerSecond != 7 || limits.TenantID != created.ID {
		t.Fatalf("get limits: %+v", limits)
	}

	status, body = controlDo(t, http.MethodPost, "/control/v1/tenants/"+created.ID+"/keys", map[string]any{
		"name": "probe",
	})
	mustStatus(t, status, body, http.StatusCreated)
	var key keyResp
	if err := json.Unmarshal(body, &key); err != nil {
		t.Fatal(err)
	}
	if len(key.ID) != 11 || len(key.SecretKey) != 64 {
		t.Fatalf("key id/secret lengths: id=%q secret=%d", key.ID, len(key.SecretKey))
	}
	for _, c := range key.SecretKey {
		if !isSecretChar(c) {
			t.Fatalf("secret charset: %q", key.SecretKey)
		}
	}
	if key.ProjectID != created.ID || key.Name != "probe" || key.Status != "active" {
		t.Fatalf("key: %+v", key)
	}
	if got := key.Permission["*"]; len(got) != 1 || got[0] != "*" {
		t.Fatalf("default permission: %+v", key.Permission)
	}
	parseTime(t, key.CreatedAt)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+created.ID+"/stats", nil)
	mustStatus(t, status, body, http.StatusOK)
	var stats struct {
		TenantID    string                     `json:"tenant_id"`
		InstanceID  string                     `json:"instance_id"`
		Stats       map[string]json.RawMessage `json:"stats"`
		CollectedAt string                     `json:"collected_at"`
	}
	if err := json.Unmarshal(body, &stats); err != nil {
		t.Fatal(err)
	}
	if stats.TenantID != created.ID || stats.InstanceID == "" {
		t.Fatalf("stats envelope: %s", body)
	}
	parseTime(t, stats.CollectedAt)
	for _, k := range []string{"msg:in", "msg:out", "bw:in", "bw:out", "conn", "chan", "sub", "msg:drop"} {
		if _, ok := stats.Stats[k]; !ok {
			t.Fatalf("stats missing %s: %s", k, body)
		}
	}

	// "0" resolves to the platform sentinel. With no tenant row, Go answers 404.
	// A path that does not resolve (GetByPublicID misses) is 400 "invalid tenant id".
	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/0", nil)
	mustStatus(t, status, body, http.StatusNotFound)
	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/0/stats", nil)
	mustStatus(t, status, body, http.StatusNotFound)

	status, body = controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": internalID})
	mustStatus(t, status, body, http.StatusCreated)
	var again tenantResp
	if err := json.Unmarshal(body, &again); err != nil {
		t.Fatal(err)
	}
	if again.ID != created.ID {
		t.Fatalf("second create id = %q, want %q", again.ID, created.ID)
	}
}

func isSecretChar(c rune) bool {
	switch {
	case c >= 'a' && c <= 'z':
		return true
	case c >= 'A' && c <= 'Z':
		return true
	case c >= '0' && c <= '9':
		return true
	case c == '-' || c == '_':
		return true
	default:
		return false
	}
}
