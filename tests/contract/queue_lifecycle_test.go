package contract

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

type jobDTO struct {
	ID          string  `json:"id"`
	QueueName   string  `json:"queue_name"`
	Status      string  `json:"status"`
	Attempt     int     `json:"attempt"`
	MaxAttempts int     `json:"max_attempts"`
	ErrorMessage string `json:"error_message"`
}

func restPutQueue(t *testing.T, prov provisioned, q string, body map[string]any) {
	t.Helper()
	status, raw := restDo(t, prov, http.MethodPut, "/queue/"+q, body)
	mustStatus(t, status, raw, http.StatusOK)
}

func restEnqueue(t *testing.T, prov provisioned, q string, payload map[string]any) string {
	t.Helper()
	status, raw := restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs", map[string]any{
		"payload": payload,
	})
	mustStatus(t, status, raw, http.StatusCreated)
	var resp struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.JobID == "" {
		t.Fatalf("enqueue: %s", raw)
	}
	return resp.JobID
}

func restPullOne(t *testing.T, prov provisioned, q, worker string) (jobID string, ok bool) {
	t.Helper()
	status, raw := restDo(t, prov, http.MethodPost, "/queue/"+q+"/pull", map[string]any{
		"worker_id":  worker,
		"batch_size": 1,
		"wait":       "2s",
	})
	mustStatus(t, status, raw, http.StatusOK)
	var resp struct {
		Jobs []struct {
			ID string `json:"id"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Jobs) == 0 {
		return "", false
	}
	return resp.Jobs[0].ID, true
}

func restNack(t *testing.T, prov provisioned, q, jobID, worker, reason, retryDelay string) {
	t.Helper()
	body := map[string]any{
		"worker_id": worker,
		"reason":    reason,
	}
	if retryDelay != "" {
		body["retry_delay"] = retryDelay
	}
	status, raw := restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+jobID+"/nack", body)
	mustStatus(t, status, raw, http.StatusOK)
}

func controlGetJob(t *testing.T, prov provisioned, q, jobID string) jobDTO {
	t.Helper()
	path := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs/%s", prov.tenantPath(), q, jobID)
	status, raw := controlDo(t, http.MethodGet, path, nil)
	mustStatus(t, status, raw, http.StatusOK)
	var job jobDTO
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	return job
}

func waitForJobStatus(t *testing.T, prov provisioned, q, jobID, want string, deadline time.Duration) jobDTO {
	t.Helper()
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		job := controlGetJob(t, prov, q, jobID)
		if job.Status == want {
			return job
		}
		time.Sleep(50 * time.Millisecond)
	}
	job := controlGetJob(t, prov, q, jobID)
	t.Fatalf("job %s status %q, want %q", jobID, job.Status, want)
	return job
}

func TestQueueNackRetryDelayAndDLQ(t *testing.T) {
	prov := provisionTenant(t, 45001)
	const q = "lifecycle-dlq"
	restPutQueue(t, prov, q, map[string]any{"max_attempts": 3})

	jobID := restEnqueue(t, prov, q, map[string]any{"n": 1})

	nackCycle := func(worker string) {
		id, ok := restPullOne(t, prov, q, worker)
		if !ok || id != jobID {
			t.Fatalf("pull job %s, got %v ok=%v", jobID, id, ok)
		}
		restNack(t, prov, q, jobID, worker, "transient", "50ms")
		time.Sleep(80 * time.Millisecond)
	}

	nackCycle("w1")
	nackCycle("w2")
	nackCycle("w3")

	job := waitForJobStatus(t, prov, q, jobID, "dlq", 5*time.Second)
	if job.Attempt < 3 {
		t.Fatalf("dlq job attempt=%d", job.Attempt)
	}
	counts := controlJobCounts(t, prov.tenantPath(), q)
	if counts.DLQ != 1 || counts.Running != 0 {
		t.Fatalf("counts after dlq: %+v", counts)
	}
}

func TestQueueCancelRunningRejectsAck(t *testing.T) {
	prov := provisionTenant(t, 45002)
	const q = "lifecycle-cancel"
	restPutQueue(t, prov, q, nil)
	jobID := restEnqueue(t, prov, q, map[string]any{"x": 1})

	id, ok := restPullOne(t, prov, q, "worker-a")
	if !ok || id != jobID {
		t.Fatalf("pull: %v", id)
	}

	path := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs/%s", prov.tenantPath(), q, jobID)
	status, body := controlDo(t, http.MethodDelete, path, nil)
	mustStatus(t, status, body, http.StatusOK)

	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+jobID+"/ack", map[string]any{
		"worker_id": "worker-a",
	})
	if status == http.StatusOK {
		t.Fatalf("ack after cancel should fail, got %s", body)
	}

	job := controlGetJob(t, prov, q, jobID)
	if job.Status != "cancelled" {
		t.Fatalf("job status %q", job.Status)
	}
}

func TestQueueManualRetryFromDLQ(t *testing.T) {
	prov := provisionTenant(t, 45003)
	const q = "lifecycle-retry"
	restPutQueue(t, prov, q, map[string]any{"max_attempts": 1})
	jobID := restEnqueue(t, prov, q, map[string]any{"r": 1})

	id, ok := restPullOne(t, prov, q, "w")
	if !ok || id != jobID {
		t.Fatal("pull")
	}
	restNack(t, prov, q, jobID, "w", "fail", "10ms")
	waitForJobStatus(t, prov, q, jobID, "dlq", 3*time.Second)

	retryPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs/%s/retry", prov.tenantPath(), q, jobID)
	status, body := controlDo(t, http.MethodPost, retryPath, nil)
	mustStatus(t, status, body, http.StatusOK)

	job := waitForJobStatus(t, prov, q, jobID, "pending", 2*time.Second)
	if job.Status != "pending" {
		t.Fatalf("after retry: %+v", job)
	}

	id, ok = restPullOne(t, prov, q, "w2")
	if !ok || id != jobID {
		t.Fatal("pull after manual retry")
	}
	status, body = restDo(t, prov, http.MethodPost, "/queue/"+q+"/jobs/"+jobID+"/ack", map[string]any{
		"worker_id": "w2",
	})
	mustStatus(t, status, body, http.StatusOK)
	counts := controlJobCounts(t, prov.tenantPath(), q)
	if counts.Completed != 1 {
		t.Fatalf("counts: %+v", counts)
	}
}

func TestWorkerRegisterAndHeartbeat(t *testing.T) {
	prov := provisionTenant(t, 45004)
	status, body := restDo(t, prov, http.MethodPost, "/workers/register", map[string]any{
		"name":   "bench-worker",
		"queues": []string{"q-a", "q-b"},
	})
	mustStatus(t, status, body, http.StatusCreated)
	var reg struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &reg); err != nil {
		t.Fatal(err)
	}
	if reg.ID == "" {
		t.Fatalf("register: %s", body)
	}

	status, body = restDo(t, prov, http.MethodPost, "/workers/heartbeat", map[string]any{
		"worker_id": reg.ID,
	})
	mustStatus(t, status, body, http.StatusOK)

	path := fmt.Sprintf("/control/v1/tenants/%s/workers", prov.tenantPath())
	status, body = controlDo(t, http.MethodGet, path, nil)
	mustStatus(t, status, body, http.StatusOK)
	var list struct {
		Workers []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"workers"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, w := range list.Workers {
		if w.ID == reg.ID && w.Name == "bench-worker" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("workers: %s", body)
	}
}

func TestRESTJobGetAndList(t *testing.T) {
	prov := provisionTenant(t, 45005)
	const q = "lifecycle-list"
	restPutQueue(t, prov, q, nil)
	jobID := restEnqueue(t, prov, q, map[string]any{"i": 1})

	status, body := restDo(t, prov, http.MethodGet, "/queue/"+q+"/jobs/"+jobID, nil)
	mustStatus(t, status, body, http.StatusOK)
	var one jobDTO
	if err := json.Unmarshal(body, &one); err != nil {
		t.Fatal(err)
	}
	if one.ID != jobID || one.Status != "pending" {
		t.Fatalf("get job: %+v", one)
	}

	status, body = restDo(t, prov, http.MethodGet, "/queue/"+q+"/jobs?status=pending", nil)
	mustStatus(t, status, body, http.StatusOK)
	var many struct {
		Jobs []jobDTO `json:"jobs"`
	}
	if err := json.Unmarshal(body, &many); err != nil {
		t.Fatal(err)
	}
	if len(many.Jobs) < 1 {
		t.Fatalf("list jobs: %s", body)
	}
}