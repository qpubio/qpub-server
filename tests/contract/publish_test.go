package contract

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestRESTPublishDeliveredOnWebSocket(t *testing.T) {
	p := provisionTenant(t, 72001)
	conn := dialAuthed(t, p.basic)
	channel := "contract-publish"

	writeJSON(t, conn, map[string]any{"action": 4, "channel": channel})
	_ = readUntil(t, conn, 5, 5*time.Second)

	status, body := restDoAuth(t, http.MethodPost, "/channel/"+channel+"/messages", p.basic, map[string]any{
		"messages": []map[string]any{
			{"event": "evt", "data": map[string]any{"n": 1}},
		},
	})
	mustStatus(t, status, body, http.StatusCreated)
	var pub struct {
		Published []struct {
			Channel      string    `json:"channel"`
			MessageID    string    `json:"message_id"`
			PublishedAt  time.Time `json:"published_at"`
			PayloadCount int       `json:"payload_count"`
		} `json:"published"`
	}
	if err := json.Unmarshal(body, &pub); err != nil {
		t.Fatal(err)
	}
	if len(pub.Published) != 1 || pub.Published[0].MessageID == "" || pub.Published[0].PayloadCount != 1 {
		t.Fatalf("publish response: %s", body)
	}
	if pub.Published[0].Channel != channel {
		t.Fatalf("channel %q", pub.Published[0].Channel)
	}

	f := readUntil(t, conn, 10, 5*time.Second)
	if f.ID != pub.Published[0].MessageID || f.Channel != channel {
		t.Fatalf("data frame: %+v want id=%s", f, pub.Published[0].MessageID)
	}
}

func TestRESTPublishWithTokenAuth(t *testing.T) {
	p := provisionTenant(t, 72002)
	status, body := restDoAuth(t, http.MethodPost, "/key/"+p.keyID+"/token/issue", p.basic, nil)
	mustStatus(t, status, body, http.StatusOK)
	var tok struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		t.Fatal(err)
	}

	conn, st, err := dialWS("Bearer "+tok.Token, "")
	if err != nil {
		t.Fatalf("dial: %v status=%d", err, st)
	}
	defer conn.Close()
	_ = readFrame(t, conn, 5*time.Second)

	channel := "token-publish"
	writeJSON(t, conn, map[string]any{"action": 4, "channel": channel})
	_ = readUntil(t, conn, 5, 5*time.Second)

	status, body = restDoAuth(t, http.MethodPost, "/channels/messages", "Bearer "+tok.Token, map[string]any{
		"channels": []string{channel},
		"messages": []map[string]any{{"event": "e", "data": "x"}},
	})
	mustStatus(t, status, body, http.StatusCreated)
	var pub struct {
		Published []struct {
			MessageID string `json:"message_id"`
			Channel   string `json:"channel"`
		} `json:"published"`
	}
	if err := json.Unmarshal(body, &pub); err != nil {
		t.Fatal(err)
	}
	if len(pub.Published) != 1 {
		t.Fatalf("published: %s", body)
	}
	f := readUntil(t, conn, 10, 5*time.Second)
	if f.ID != pub.Published[0].MessageID {
		t.Fatalf("id %+v vs %s", f, pub.Published[0].MessageID)
	}
}

func TestRESTPublishPermissionDenied(t *testing.T) {
	p := provisionTenant(t, 72003)
	status, body := restDoAuth(t, http.MethodPost, "/key/"+p.keyID+"/token/issue", p.basic, map[string]any{
		"permission": map[string][]string{"allowed": {"subscribe"}},
	})
	mustStatus(t, status, body, http.StatusOK)
	var tok struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		t.Fatal(err)
	}
	status, body = restDoAuth(t, http.MethodPost, "/channel/denied/messages", "Bearer "+tok.Token, map[string]any{
		"messages": []map[string]any{{"data": 1}},
	})
	if status != http.StatusForbidden {
		t.Fatalf("status %d want 403: %s", status, body)
	}
}