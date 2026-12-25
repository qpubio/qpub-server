package contract

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestInboundRateLimitRESTAndWS(t *testing.T) {
	p := p8Provision(t, 83001)
	status, body := controlDo(t, http.MethodPut, "/control/v1/tenants/"+p.path+"/limits", map[string]any{
		"inbound_per_second":  10,
		"outbound_per_second": -1,
	})
	mustStatus(t, status, body, http.StatusOK)

	msg := map[string]any{
		"messages": []map[string]any{{"event": "e", "data": map[string]any{"n": 1}}},
	}
	for i := 0; i < 10; i++ {
		status, body = restDoAuth(t, http.MethodPost, "/channel/limit-rest/messages", p.basic, msg)
		mustStatus(t, status, body, http.StatusCreated)
	}
	status, body = restDoAuth(t, http.MethodPost, "/channel/limit-rest/messages", p.basic, msg)
	if status != http.StatusTooManyRequests {
		t.Fatalf("11th REST publish status %d, want 429: %s", status, body)
	}
	var limited struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &limited); err != nil {
		t.Fatal(err)
	}
	if limited.Code != "RATE_LIMITED" || limited.Message != "Rate limit exceeded" {
		t.Fatalf("REST 429 body: %s", body)
	}

	time.Sleep(1100 * time.Millisecond)

	conn := dialAuthed(t, p.basic)
	for i := 0; i < 10; i++ {
		writeJSON(t, conn, map[string]any{
			"action":   8,
			"channel":  "limit-ws",
			"messages": []map[string]any{{"event": "e", "data": i}},
		})
		f := readUntil(t, conn, 9, 5*time.Second)
		if f.Action != 9 {
			t.Fatalf("publish %d ack: %+v", i+1, f)
		}
	}
	writeJSON(t, conn, map[string]any{
		"action":   8,
		"channel":  "limit-ws",
		"messages": []map[string]any{{"event": "e", "data": 11}},
	})
	f := readRateLimited(t, conn, 5*time.Second)
	if f.Action == 9 {
		t.Fatalf("11th WS publish was accepted: %+v", f)
	}
	if os.Getenv("ENGINE") == "rust" {
		if f.Action != 11 || f.Error == nil || f.Error.Code != 42900 {
			t.Fatalf("11th WS publish: %+v", f)
		}
	} else if f.Error != nil && f.Error.Code != 42900 {
		t.Fatalf("11th WS publish: %+v", f)
	}
}

func readRateLimited(t *testing.T, conn *wsConn, d time.Duration) wsFrame {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			t.Fatal("timeout waiting for rate-limit error")
		}
		f := readFrame(t, conn, remain)
		if f.Action == 9 {
			return f
		}
		if f.Error != nil && f.Error.Code == 42900 {
			return f
		}
		if f.Action == 8 || f.Action == 11 {
			return f
		}
	}
}

type p8Tenant struct {
	path  string
	basic string
	keyID string
}

func p8Provision(t *testing.T, id int) p8Tenant {
	t.Helper()
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants", map[string]any{"id": id})
	mustStatus(t, status, body, http.StatusCreated)
	var created map[string]any
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}
	path := tenantWireID(t, created["id"])
	limits := map[string]any{"inbound_per_second": -1, "outbound_per_second": -1}
	status, body = controlDo(t, http.MethodPut, "/control/v1/tenants/"+path+"/limits", limits)
	mustStatus(t, status, body, http.StatusOK)
	status, body = controlDo(t, http.MethodPost, "/control/v1/tenants/"+path+"/keys", map[string]any{
		"name":       "p8",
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
	return p8Tenant{
		path:  path,
		basic: "Basic " + b64(key.ID+":"+key.SecretKey),
		keyID: key.ID,
	}
}

func tenantWireID(t *testing.T, raw any) string {
	t.Helper()
	switch v := raw.(type) {
	case float64:
		return strconv.FormatInt(int64(v), 10)
	case string:
		if v == "" {
			t.Fatal("empty tenant id")
		}
		return v
	case json.Number:
		return v.String()
	default:
		t.Fatalf("tenant id type %T", raw)
		return ""
	}
}

func p8CreateKey(t *testing.T, tenantPath, name string, permission map[string][]string) string {
	t.Helper()
	status, body := controlDo(t, http.MethodPost, "/control/v1/tenants/"+tenantPath+"/keys", map[string]any{
		"name":       name,
		"permission": permission,
	})
	mustStatus(t, status, body, http.StatusCreated)
	var key keyResp
	if err := json.Unmarshal(body, &key); err != nil {
		t.Fatal(err)
	}
	if key.ID == "" || key.SecretKey == "" {
		t.Fatalf("key response: %s", body)
	}
	return "Basic " + b64(fmt.Sprintf("%s:%s", key.ID, key.SecretKey))
}
