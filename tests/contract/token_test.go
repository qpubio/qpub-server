package contract

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTokenIssueAndWSAccessToken(t *testing.T) {
	p := provisionTenant(t, 71001)

	status, body := restDoAuth(t, http.MethodPost, "/key/"+p.keyID+"/token/issue", p.basic, map[string]any{
		"alias": "contract-alias",
	})
	mustStatus(t, status, body, http.StatusOK)
	var tok struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		t.Fatal(err)
	}
	if tok.Token == "" {
		t.Fatalf("empty token: %s", body)
	}

	q := url.QueryEscape(tok.Token)
	conn, st, err := dialWSQuery("access_token=" + q + "&alias=ws-alias")
	if err != nil {
		t.Fatalf("dial ws token: %v status=%d", err, st)
	}
	defer conn.Close()
	f := readFrame(t, conn, 5*time.Second)
	if f.Action != 1 {
		t.Fatalf("connected: %+v", f)
	}

	status, body = restDoAuth(t, http.MethodPost, "/key/"+p.keyID+"/token/issue", p.basic, map[string]any{
		"permission": map[string][]string{"narrow": {"subscribe"}},
	})
	mustStatus(t, status, body, http.StatusOK)
	if err := json.Unmarshal(body, &tok); err != nil {
		t.Fatal(err)
	}
	conn2, st, err := dialWSQuery("access_token=" + url.QueryEscape(tok.Token))
	if err != nil {
		t.Fatalf("dial narrowed: %v status=%d", err, st)
	}
	defer conn2.Close()
	_ = readFrame(t, conn2, 5*time.Second)
	writeJSON(t, conn2, map[string]any{"action": 4, "channel": "other"})
	errF := readUntil(t, conn2, 11, 5*time.Second)
	if errF.Error == nil || errF.Error.Code != 40300 {
		t.Fatalf("want forbidden subscribe, got %+v", errF)
	}
}

func TestTokenRequestReissues(t *testing.T) {
	p := provisionTenant(t, 71002)
	ts := time.Now().Unix()
	perm := map[string][]string{"req": {"publish", "subscribe"}}
	permJSON, err := json.Marshal(perm)
	if err != nil {
		t.Fatal(err)
	}
	canonical := strings.Join([]string{
		"aki=" + p.keyID,
		"timestamp=" + strconv.FormatInt(ts, 10),
		"alias=from-request",
		"permission=" + string(permJSON),
	}, "\n")
	mac := hmac.New(sha256.New, []byte(p.secret))
	mac.Write([]byte(canonical))
	sig := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	bodyIn := map[string]any{
		"aki":        p.keyID,
		"timestamp":  ts,
		"alias":      "from-request",
		"permission": perm,
		"signature":  sig,
	}
	status, body := restDoAuth(t, http.MethodPost, "/key/"+p.keyID+"/token/request", "", bodyIn)
	mustStatus(t, status, body, http.StatusOK)
	var tok struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		t.Fatal(err)
	}
	if tok.Token == "" {
		t.Fatalf("empty token: %s", body)
	}
	conn, st, err := dialWS("Bearer "+tok.Token, "")
	if err != nil {
		t.Fatalf("dial bearer: %v status=%d", err, st)
	}
	defer conn.Close()
	f := readFrame(t, conn, 5*time.Second)
	if f.Action != 1 {
		t.Fatalf("connected: %+v", f)
	}
	writeJSON(t, conn, map[string]any{"action": 4, "channel": "req"})
	sub := readUntil(t, conn, 5, 5*time.Second)
	if sub.Channel != "req" {
		t.Fatalf("subscribed: %+v", sub)
	}
}

func dialWSQuery(query string) (*wsConn, int, error) {
	return dialWS("", query)
}