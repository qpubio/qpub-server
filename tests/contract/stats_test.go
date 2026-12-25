package contract

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestGETStatsAfterPublishDoesNotReset(t *testing.T) {
	p := p8Provision(t, 83002)
	publish := func(n int) {
		t.Helper()
		status, body := restDoAuth(t, http.MethodPost, "/channel/stats-get/messages", p.basic, map[string]any{
			"messages": []map[string]any{{"event": "e", "data": n}},
		})
		mustStatus(t, status, body, http.StatusCreated)
	}
	publish(1)
	// Go's Redis snapshot creates accumulating keys on the first tick and
	// treats a missing key as a harvest reset, so the first publish can land
	// as zero. A second publish after that tick is visible on GET.
	time.Sleep(700 * time.Millisecond)
	publish(2)

	stats := waitStats(t, p.path, func(s map[string]int64) bool { return s["msg:in"] >= 1 })
	if stats["msg:in"] < 1 {
		t.Fatalf("msg:in after publish: %+v", stats)
	}
	again := getTenantStats(t, p.path)
	if again["msg:in"] < stats["msg:in"] {
		t.Fatalf("GET stats reset counters: first=%+v second=%+v", stats, again)
	}
	for _, k := range []string{"msg:in", "msg:out", "bw:in", "bw:out", "conn", "chan", "sub", "msg:drop"} {
		if _, ok := again[k]; !ok {
			t.Fatalf("stats missing %s: %+v", k, again)
		}
	}
}

func TestControlServerMetricsConnectionsChannels(t *testing.T) {
	p := p8Provision(t, 83003)
	status, body := controlDo(t, http.MethodGet, "/control/v1/server", nil)
	mustStatus(t, status, body, http.StatusOK)
	var server map[string]any
	if err := json.Unmarshal(body, &server); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"instance_id", "server_id", "vm_name", "version", "started_at", "uptime_sec"} {
		if _, ok := server[k]; !ok {
			t.Fatalf("server missing %s: %s", k, body)
		}
	}

	status, body = controlDo(t, http.MethodGet, "/control/v1/metrics", nil)
	mustStatus(t, status, body, http.StatusOK)
	var metrics struct {
		InstanceID  string           `json:"instance_id"`
		TenantCount int64            `json:"tenant_count"`
		Stats       map[string]int64 `json:"stats"`
		CollectedAt string           `json:"collected_at"`
	}
	if err := json.Unmarshal(body, &metrics); err != nil {
		t.Fatal(err)
	}
	if metrics.InstanceID == "" {
		t.Fatalf("metrics: %s", body)
	}
	for _, k := range []string{"conn", "chan", "sub", "msg:in", "msg:out", "msg:drop", "bw:in", "bw:out"} {
		if _, ok := metrics.Stats[k]; !ok {
			t.Fatalf("metrics missing %s: %s", k, body)
		}
	}

	conn := dialAuthed(t, p.basic)
	writeJSON(t, conn, map[string]any{"action": 4, "channel": "stats-chan"})
	_ = readUntil(t, conn, 5, 5*time.Second)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+p.path+"/connections", nil)
	mustStatus(t, status, body, http.StatusOK)
	var conns struct {
		Connections []map[string]any `json:"connections"`
		Pagination  map[string]any   `json:"pagination"`
	}
	if err := json.Unmarshal(body, &conns); err != nil {
		t.Fatal(err)
	}
	if len(conns.Connections) < 1 {
		t.Fatalf("connections: %s", body)
	}
	c0 := conns.Connections[0]
	for _, k := range []string{"id", "tenant_id", "remote_addr", "user_agent", "state", "created_at", "last_recv_at", "last_sent_at", "messages_sent", "messages_recv", "bytes_sent", "bytes_recv"} {
		if _, ok := c0[k]; !ok {
			t.Fatalf("connection missing %s: %s", k, body)
		}
	}
	assertPagination(t, conns.Pagination, body)

	status, body = controlDo(t, http.MethodGet, "/control/v1/tenants/"+p.path+"/channels?page=1&per_page=10", nil)
	mustStatus(t, status, body, http.StatusOK)
	var chans struct {
		Channels   []map[string]any `json:"channels"`
		Pagination map[string]any   `json:"pagination"`
	}
	if err := json.Unmarshal(body, &chans); err != nil {
		t.Fatal(err)
	}
	if len(chans.Channels) < 1 {
		t.Fatalf("channels: %s", body)
	}
	found := false
	for _, ch := range chans.Channels {
		if ch["name"] == "stats-chan" {
			found = true
			for _, k := range []string{"name", "tenant_id", "local_subscriptions", "is_active"} {
				if _, ok := ch[k]; !ok {
					t.Fatalf("channel missing %s: %s", k, body)
				}
			}
		}
	}
	if !found {
		t.Fatalf("channel stats-chan missing: %s", body)
	}
	assertPagination(t, chans.Pagination, body)
}

func TestHarvestFanoutThenZeros(t *testing.T) {
	if os.Getenv("ENGINE") != "rust" {
		t.Skip("harvest route exists only on the Rust engine")
	}
	p := p8Provision(t, 83004)
	const subsN = 10
	subs := make([]*wsConn, subsN)
	for i := 0; i < subsN; i++ {
		subs[i] = dialAuthed(t, p.basic)
		writeJSON(t, subs[i], map[string]any{"action": 4, "channel": "harvest"})
		_ = readUntil(t, subs[i], 5, 5*time.Second)
	}
	for i := 0; i < 1000; i++ {
		status, body := restDoAuth(t, http.MethodPost, "/channel/harvest/messages", p.basic, map[string]any{
			"messages": []map[string]any{{"event": "e", "data": i}},
		})
		mustStatus(t, status, body, http.StatusCreated)
	}

	before := getTenantStats(t, p.path)
	if before["msg:in"] != 1000 || before["msg:out"] != 10000 {
		t.Fatalf("GET stats before harvest: %+v", before)
	}

	status, body := controlDo(t, http.MethodPost, "/control/v1/stats/harvest", nil)
	mustStatus(t, status, body, http.StatusOK)
	first := decodeHarvest(t, body)
	row := harvestTenant(t, first, 83004)
	if row["msg:in"] != 1000 || row["msg:out"] != 10000 {
		t.Fatalf("first harvest: %+v body=%s", row, body)
	}

	after := getTenantStats(t, p.path)
	if after["msg:in"] != 0 || after["msg:out"] != 0 {
		t.Fatalf("GET after harvest still accumulating: %+v", after)
	}

	status, body = controlDo(t, http.MethodPost, "/control/v1/stats/harvest", nil)
	mustStatus(t, status, body, http.StatusOK)
	second := decodeHarvest(t, body)
	row = harvestTenant(t, second, 83004)
	if row["msg:in"] != 0 || row["msg:out"] != 0 || row["msg:drop"] != 0 || row["bw:in"] != 0 || row["bw:out"] != 0 {
		t.Fatalf("second harvest: %+v body=%s", row, body)
	}
}

type harvestResp struct {
	InstanceID  string `json:"instance_id"`
	CollectedAt string `json:"collected_at"`
	Tenants     []struct {
		TenantID int64            `json:"tenant_id"`
		Stats    map[string]int64 `json:"stats"`
	} `json:"tenants"`
}

func decodeHarvest(t *testing.T, body []byte) harvestResp {
	t.Helper()
	var h harvestResp
	if err := json.Unmarshal(body, &h); err != nil {
		t.Fatal(err)
	}
	if h.InstanceID == "" || h.CollectedAt == "" {
		t.Fatalf("harvest envelope: %s", body)
	}
	parseTime(t, h.CollectedAt)
	return h
}

func harvestTenant(t *testing.T, h harvestResp, id int64) map[string]int64 {
	t.Helper()
	for _, row := range h.Tenants {
		if row.TenantID == id {
			for _, k := range []string{"msg:in", "msg:out", "msg:drop", "bw:in", "bw:out"} {
				if _, ok := row.Stats[k]; !ok {
					t.Fatalf("harvest stats missing %s", k)
				}
			}
			return row.Stats
		}
	}
	t.Fatalf("harvest missing tenant %d: %+v", id, h.Tenants)
	return nil
}

func getTenantStats(t *testing.T, path string) map[string]int64 {
	t.Helper()
	status, body := controlDo(t, http.MethodGet, "/control/v1/tenants/"+path+"/stats", nil)
	mustStatus(t, status, body, http.StatusOK)
	var stats struct {
		Stats map[string]json.RawMessage `json:"stats"`
	}
	if err := json.Unmarshal(body, &stats); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for k, raw := range stats.Stats {
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil {
			var f float64
			if err2 := json.Unmarshal(raw, &f); err2 != nil {
				t.Fatalf("stat %s: %s", k, raw)
			}
			n = int64(f)
		}
		out[k] = n
	}
	return out
}

func waitStats(t *testing.T, path string, ok func(map[string]int64) bool) map[string]int64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last map[string]int64
	for time.Now().Before(deadline) {
		last = getTenantStats(t, path)
		if ok(last) {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("stats condition not met: %+v", last)
	return last
}

func assertPagination(t *testing.T, page map[string]any, body []byte) {
	t.Helper()
	for _, k := range []string{"total", "per_page", "current_page", "last_page"} {
		if _, ok := page[k]; !ok {
			t.Fatalf("pagination missing %s: %s", k, body)
		}
	}
}
