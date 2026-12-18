package contract

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func benchBaseline(t *testing.T) string {
	t.Helper()
	here, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(here, "..", "..", "bench", "baseline", "go-edefc7c")
}

func serverEngine(t *testing.T) string {
	t.Helper()
	if e := os.Getenv("ENGINE"); e != "" {
		return e
	}
	return "go"
}

// kill9AndRestart sends SIGKILL to the running probe server and starts it again
// without wiping DATA_DIR (unlike a fresh run.sh invocation).
func kill9AndRestart(t *testing.T) {
	t.Helper()
	bench := benchBaseline(t)
	pidfile := filepath.Join(bench, ".run", "srv.pid")
	raw, err := os.ReadFile(pidfile)
	if err != nil {
		t.Fatalf("read pidfile: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatalf("pid: %v", err)
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatalf("kill -9 pid %d: %v", pid, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if syscall.Kill(pid, 0) != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cmd := exec.Command(filepath.Join(bench, "server.sh"), "start")
	cmd.Env = append(os.Environ(), "ENGINE="+serverEngine(t), "WIPE_RAFT_DATA=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("server.sh start after kill -9: %v\n%s", err, out)
	}
	for _, port := range healthPorts {
		ok := false
		for range 150 {
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/health", port))
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					ok = true
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !ok {
			t.Fatalf("not healthy on :%d after restart", port)
		}
	}
}

func TestControlMetaListAndKeys(t *testing.T) {
	const internalID = 43001
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": internalID})
	mustStatus(t, status, body, http.StatusCreated)
	var created tenantResp
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants?per_page=100", nil)
	mustStatus(t, status, body, http.StatusOK)
	var listed struct {
		Tenants []tenantResp `json:"tenants"`
		Pagination struct {
			Total int `json:"total"`
		} `json:"pagination"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ten := range listed.Tenants {
		if ten.ID == created.ID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("list tenants missing %d: %s", created.ID, body)
	}

	status, body = controlDo(t, http.MethodPost, "/control/v1/tenants/"+tenantPath(created.ID)+"/keys", map[string]any{
		"name": "alpha",
	})
	mustStatus(t, status, body, http.StatusCreated)
	var keyA keyResp
	if err := json.Unmarshal(body, &keyA); err != nil {
		t.Fatal(err)
	}

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+tenantPath(created.ID)+"/keys", nil)
	mustStatus(t, status, body, http.StatusOK)
	var keysWrap struct {
		Keys []keyResp `json:"keys"`
	}
	if err := json.Unmarshal(body, &keysWrap); err != nil {
		t.Fatal(err)
	}
	if len(keysWrap.Keys) < 1 {
		t.Fatalf("expected keys: %s", body)
	}

	status, body = controlDo(t, http.MethodPut, "/control/v1/tenants/"+tenantPath(created.ID)+"/keys/"+keyA.ID, map[string]any{
		"name":   "renamed",
		"status": "inactive",
	})
	mustStatus(t, status, body, http.StatusOK)
	var updated keyResp
	if err := json.Unmarshal(body, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Name != "renamed" || updated.Status != "inactive" || updated.SecretKey != keyA.SecretKey {
		t.Fatalf("update key: %+v", updated)
	}

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+tenantPath(created.ID)+"/limits", nil)
	mustStatus(t, status, body, http.StatusOK)

	status, body = controlDo(t, http.MethodDelete, "/control/v1/tenants/"+tenantPath(created.ID)+"/keys/"+keyA.ID, nil)
	mustStatus(t, status, body, http.StatusNoContent)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+tenantPath(created.ID)+"/keys", nil)
	mustStatus(t, status, body, http.StatusOK)
	if err := json.Unmarshal(body, &keysWrap); err != nil {
		t.Fatal(err)
	}
	for _, k := range keysWrap.Keys {
		if k.ID == keyA.ID {
			t.Fatalf("deleted key still listed: %s", body)
		}
	}
}

func TestControlMetaSurvivesKill9(t *testing.T) {
	if testing.Short() {
		t.Skip("restart contract")
	}
	const internalID = 44002
	p := provisionTenant(t, internalID)

	kill9AndRestart(t)

	status, body := controlDo(t, http.MethodGet, "/control/v1/tenants/"+p.tenantPath(), nil)
	mustStatus(t, status, body, http.StatusOK)

	ws, code, err := dialWS(p.basic, "")
	if err != nil || code != 101 {
		t.Fatalf("ws after restart: code=%d err=%v", code, err)
	}
	defer ws.Close()
	writeJSON(t, ws, map[string]any{"action": 4, "channel": "durable-channel"})
	subscribed := readUntil(t, ws, 5, 5*time.Second)
	if subscribed.Channel != "durable-channel" || subscribed.SubscriptionID == "" {
		t.Fatalf("subscribed: %+v", subscribed)
	}
}

func TestControlMetaBulkCreateSurvivesKill9(t *testing.T) {
	if testing.Short() {
		t.Skip("bulk restart contract")
	}
	type created struct {
		id int64
	}
	const base = 450000
	var ok []created
	for i := range 1000 {
		id := base + i
		status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": id})
		if status != http.StatusCreated {
			t.Fatalf("create %d: status %d %s", id, status, body)
		}
		var ten tenantResp
		if err := json.Unmarshal(body, &ten); err != nil {
			t.Fatal(err)
		}
		ok = append(ok, created{id: ten.ID})
	}

	kill9AndRestart(t)

	for i, c := range ok {
		status, body := controlDo(t, http.MethodGet, "/control/v1/tenants/"+tenantPath(c.id), nil)
		if status != http.StatusOK {
			t.Fatalf("get after restart [%d] %d: status %d %s", i, c.id, status, body)
		}
	}
}

func TestControlMetaRaftMetrics(t *testing.T) {
	if serverEngine(t) != "rust" {
		t.Skip("rustOnly: raft_log_syncs and raft_proposals")
	}
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": 46003})
	mustStatus(t, status, body, http.StatusCreated)

	status, body = controlDo(t, http.MethodGet, "/control/v1/metrics", nil)
	mustStatus(t, status, body, http.StatusOK)
	var metrics struct {
		Stats map[string]int64 `json:"stats"`
	}
	if err := json.Unmarshal(body, &metrics); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"raft_log_syncs", "raft_proposals"} {
		if _, exists := metrics.Stats[k]; !exists {
			t.Fatalf("metrics missing %s: %s", k, body)
		}
	}
	if metrics.Stats["raft_proposals"] < 1 {
		t.Fatalf("expected raft_proposals >= 1: %v", metrics.Stats)
	}
}