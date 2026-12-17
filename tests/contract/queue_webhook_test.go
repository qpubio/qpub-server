package contract

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

type webhookDelivery struct {
	Headers http.Header
	Body    []byte
}

func startWebhookReceiver(t *testing.T) (url string, deliveries <-chan webhookDelivery, setStatus func(int)) {
	t.Helper()
	ch := make(chan webhookDelivery, 16)
	var status atomic.Int32
	status.Store(http.StatusOK)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		select {
		case ch <- webhookDelivery{Headers: r.Header.Clone(), Body: body}:
		default:
		}
		w.WriteHeader(int(status.Load()))
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String(), ch, func(code int) {
		status.Store(int32(code))
	}
}

func collectWebhook(t *testing.T, ch <-chan webhookDelivery, within time.Duration) webhookDelivery {
	t.Helper()
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case d := <-ch:
		return d
	case <-timer.C:
		t.Fatal("timed out waiting for webhook delivery")
		return webhookDelivery{}
	}
}

func TestQueueWebhookPayloadAndHeaders(t *testing.T) {
	hookURL, hookCh, _ := startWebhookReceiver(t)
	prov := provisionTenant(t, 45001)
	const q = "wh-smoke"

	restPutQueue(t, prov, q, map[string]any{
		"webhook_url":    hookURL,
		"webhook_secret": "sekrit",
	})

	jobID := restEnqueue(t, prov, q, map[string]any{"n": 42})
	pulled, ok := restPullOne(t, prov, q, "w1")
	if !ok || pulled != jobID {
		t.Fatalf("pull job: got %q ok=%v", pulled, ok)
	}

	status, body := restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+jobID+"/ack", map[string]any{
		"worker_id": "w1",
		"result":    map[string]any{"ok": true},
	})
	mustStatus(t, status, body, http.StatusOK)

	d := collectWebhook(t, hookCh, 10*time.Second)

	var payload struct {
		JobID   string          `json:"jobId"`
		Queue   string          `json:"queue"`
		Payload json.RawMessage `json:"payload"`
		Attempt int             `json:"attempt"`
	}
	if err := json.Unmarshal(d.Body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.JobID != jobID {
		t.Fatalf("jobId: got %q want %q", payload.JobID, jobID)
	}
	if payload.Queue != q {
		t.Fatalf("queue: got %q want %q", payload.Queue, q)
	}
	if payload.Attempt < 1 {
		t.Fatalf("attempt: %d", payload.Attempt)
	}
	var inner struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(payload.Payload, &inner); err != nil || inner.N != 42 {
		t.Fatalf("payload body: %s", payload.Payload)
	}
	if ct := d.Headers.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type: %q", ct)
	}
	mac := hmac.New(sha256.New, []byte("sekrit"))
	mac.Write(d.Body)
	wantSig := hex.EncodeToString(mac.Sum(nil))
	if got := d.Headers.Get("X-QPub-Signature"); got != wantSig {
		t.Fatalf("X-QPub-Signature: got %q want %q", got, wantSig)
	}
}

func TestQueueWebhookKill9DeliversAtLeastOnce(t *testing.T) {
	if serverEngine(t) != "rust" {
		t.Skip("rustOnly: replicated webhook outbox survives SIGKILL")
	}
	// Full contract already SIGKILLs the server three times; a fourth kill in the
	// same DATA_DIR can leave group-1 logs purged ahead of the snapshot.
	// CONTRACT_WEBHOOK_KILL9=1 ./run.sh rust -run TestQueueWebhookKill9 -count=1
	if os.Getenv("CONTRACT_WEBHOOK_KILL9") != "1" {
		t.Skip("set CONTRACT_WEBHOOK_KILL9=1 for kill-9 outbox durability")
	}

	hookURL, hookCh, setStatus := startWebhookReceiver(t)
	setStatus(http.StatusServiceUnavailable)
	prov := provisionTenant(t, 45002)
	const q = "wh-kill9"

	restPutQueue(t, prov, q, map[string]any{"webhook_url": hookURL})
	jobID := restEnqueue(t, prov, q, map[string]any{"x": 1})
	pulled, ok := restPullOne(t, prov, q, "w1")
	if !ok || pulled != jobID {
		t.Fatalf("pull: %q", pulled)
	}
	status, body := restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+jobID+"/ack", map[string]any{
		"worker_id": "w1",
	})
	mustStatus(t, status, body, http.StatusOK)

	waitForWebhookAttempt(t, hookCh, 5*time.Second)
	kill9AndRestart(t)
	setStatus(http.StatusOK)

	var count int
	var lastJobID string
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && count == 0 {
		select {
		case d := <-hookCh:
			var payload struct {
				JobID string `json:"jobId"`
			}
			if err := json.Unmarshal(d.Body, &payload); err != nil {
				t.Fatal(err)
			}
			lastJobID = payload.JobID
			count++
		default:
			time.Sleep(50 * time.Millisecond)
		}
	}
	if count < 1 {
		t.Fatal("no webhook delivery after restart")
	}
	if lastJobID != jobID {
		t.Fatalf("jobId on delivery: got %q want %q", lastJobID, jobID)
	}
	// Drain possible duplicates; every copy must carry the same job id.
	for {
		select {
		case d := <-hookCh:
			var payload struct {
				JobID string `json:"jobId"`
			}
			if err := json.Unmarshal(d.Body, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.JobID != jobID {
				t.Fatalf("duplicate delivery jobId: got %q want %q", payload.JobID, jobID)
			}
		default:
			return
		}
	}
}

func waitForWebhookAttempt(t *testing.T, ch <-chan webhookDelivery, within time.Duration) {
	t.Helper()
	collectWebhook(t, ch, within)
}