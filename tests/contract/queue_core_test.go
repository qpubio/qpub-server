package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func restURL(path string) string {
	return "http://127.0.0.1:8111/v1" + path
}

func restDoAuth(t *testing.T, method, path, auth string, in any) (int, []byte) {
	t.Helper()
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, restURL(path), body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func restDo(t *testing.T, prov provisioned, method, path string, in any) (int, []byte) {
	return restDoAuth(t, method, path, prov.basic, in)
}

type jobCountsResp struct {
	Pending   int64 `json:"pending"`
	Scheduled int64 `json:"scheduled"`
	Running   int64 `json:"running"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
	Cancelled int64 `json:"cancelled"`
	DLQ       int64 `json:"dlq"`
}

func controlJobCounts(t *testing.T, tenantPublicID, queue string) jobCountsResp {
	t.Helper()
	path := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs/counts", tenantPublicID, queue)
	status, body := controlDo(t, http.MethodGet, path, nil)
	mustStatus(t, status, body, http.StatusOK)
	var counts jobCountsResp
	if err := json.Unmarshal(body, &counts); err != nil {
		t.Fatal(err)
	}
	return counts
}

func TestQueueCoreEnqueuePullAck(t *testing.T) {
	prov := provisionTenant(t, 44001)
	const q = "core-smoke"
	status, body := restDo(t, prov, http.MethodPut, "/queue/"+q, nil)
	mustStatus(t, status, body, http.StatusOK)

	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs", map[string]any{
		"payload": map[string]any{"n": 1},
	})
	mustStatus(t, status, body, http.StatusCreated)

	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/pull", map[string]any{
		"worker_id":  "w1",
		"batch_size": 1,
		"wait":       "0s",
	})
	mustStatus(t, status, body, http.StatusOK)
	var pulled struct {
		Jobs []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal(body, &pulled); err != nil {
		t.Fatal(err)
	}
	if len(pulled.Jobs) != 1 || pulled.Jobs[0].Status != "running" {
		t.Fatalf("pull: %s", body)
	}

	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+pulled.Jobs[0].ID+"/ack", map[string]any{
		"worker_id": "w1",
		"result":    map[string]any{"ok": true},
	})
	mustStatus(t, status, body, http.StatusOK)

	counts := controlJobCounts(t, prov.tenantPath(), q)
	if counts.Completed != 1 || counts.Running != 0 || counts.Pending != 0 {
		t.Fatalf("counts after ack: %+v", counts)
	}
}

func TestQueuePullWaitsForLateEnqueue(t *testing.T) {
	prov := provisionTenant(t, 44002)
	const q = "pull-wait"
	status, body := restDo(t, prov, http.MethodPut, "/queue/"+q, nil)
	mustStatus(t, status, body, http.StatusOK)

	ready := make(chan struct{})
	var pullLatency time.Duration
	go func() {
		start := time.Now()
		pullStatus, pullBody := restDo(t, prov, http.MethodPost, "/queue/"+q+"/pull", map[string]any{
			"worker_id":  "waiter",
			"batch_size": 1,
			"wait":       "5s",
		})
		pullLatency = time.Since(start)
		mustStatus(t, pullStatus, pullBody, http.StatusOK)
		var resp struct {
			Jobs []struct{ ID string } `json:"jobs"`
		}
		if err := json.Unmarshal(pullBody, &resp); err != nil {
			t.Error(err)
			return
		}
		if len(resp.Jobs) != 1 {
			t.Errorf("pull jobs: %s", pullBody)
			return
		}
		close(ready)
	}()

	time.Sleep(1 * time.Second)
	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs", map[string]any{
		"payload": map[string]any{"wake": true},
	})
	mustStatus(t, status, body, http.StatusCreated)

	select {
	case <-ready:
	case <-time.After(6 * time.Second):
		t.Fatal("pull did not return before wait deadline")
	}
	if pullLatency < 900*time.Millisecond || pullLatency > 5*time.Second {
		t.Fatalf("pull latency %v, want ~1s–5s (wake before wait expires)", pullLatency)
	}
	t.Logf("pull_wake_latency_ms=%.1f", pullLatency.Seconds()*1000)
}

func TestQueueKill9MidDrainRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	prov := provisionTenant(t, 44003)
	const q = "kill-drain"
	const total = 400

	status, body := restDo(t, prov, http.MethodPut, "/queue/"+q, nil)
	mustStatus(t, status, body, http.StatusOK)

	for i := 0; i < total; i++ {
		status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs", map[string]any{
			"payload": map[string]any{"i": i},
		})
		mustStatus(t, status, body, http.StatusCreated)
	}

	var acked atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		worker := fmt.Sprintf("w-%d", w)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				st, b := restDo(t, prov, http.MethodPost, "/queue/"+q+"/pull", map[string]any{
					"worker_id":  worker,
					"batch_size": 4,
					"wait":       "0s",
				})
				if st != http.StatusOK {
					continue
				}
				var resp struct {
					Jobs []struct{ ID string } `json:"jobs"`
				}
				if err := json.Unmarshal(b, &resp); err != nil {
					continue
				}
				for _, job := range resp.Jobs {
					_, _ = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+job.ID+"/ack", map[string]any{
						"worker_id": worker,
					})
					if acked.Add(1) >= int64(total)/2 {
						return
					}
				}
			}
		}()
	}

	deadline := time.Now().Add(30 * time.Second)
	for acked.Load() < int64(total)/4 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	kill9AndRestart(t)

	// Default visibility timeout is 30s; wait for lease expiry on in-flight jobs.
	time.Sleep(31 * time.Second)

	seen := make(map[string]struct{})
	for len(seen) < total {
		st, b := restDo(t, prov, http.MethodPost, "/queue/"+q+"/pull", map[string]any{
			"worker_id":  "finisher",
			"batch_size": 8,
			"wait":       "2s",
		})
		mustStatus(t, st, b, http.StatusOK)
		var resp struct {
			Jobs []struct{ ID string } `json:"jobs"`
		}
		if err := json.Unmarshal(b, &resp); err != nil {
			t.Fatal(err)
		}
		if len(resp.Jobs) == 0 {
			counts := controlJobCounts(t, prov.tenantPath(), q)
			if counts.Completed == int64(total) {
				break
			}
			continue
		}
		for _, job := range resp.Jobs {
			if _, ok := seen[job.ID]; ok {
				t.Fatalf("duplicate pull of job %s", job.ID)
			}
			seen[job.ID] = struct{}{}
			st, b = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+job.ID+"/ack", map[string]any{
				"worker_id": "finisher",
			})
			mustStatus(t, st, b, http.StatusOK)
		}
	}

	counts := controlJobCounts(t, prov.tenantPath(), q)
	if counts.Completed != int64(total) {
		t.Fatalf("completed %d, want %d; counts=%+v", counts.Completed, total, counts)
	}
}