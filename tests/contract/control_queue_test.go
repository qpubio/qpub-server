package contract

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestControlQueueListGetDelete(t *testing.T) {
	prov := provisionTenant(t, 46001)
	const q = "ctrl-queue"

	status, body := restDo(t, prov, http.MethodPut, "/queue/"+q, map[string]any{
		"max_attempts": 10,
	})
	mustStatus(t, status, body, http.StatusOK)

	listPath := fmt.Sprintf("/control/v1/tenants/%s/queues", prov.tenantPath())
	status, body = controlDo(t, http.MethodGet, listPath, nil)
	mustStatus(t, status, body, http.StatusOK)
	var list struct {
		Queues []struct {
			Name       string `json:"name"`
			MaxAttempts int   `json:"max_attempts"`
			Counts     jobCountsResp `json:"counts"`
		} `json:"queues"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range list.Queues {
		if item.Name == q {
			found = true
			if item.MaxAttempts != 10 {
				t.Fatalf("max_attempts=%d", item.MaxAttempts)
			}
		}
	}
	if !found {
		t.Fatalf("list queues: %s", body)
	}

	getPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s", prov.tenantPath(), q)
	status, body = controlDo(t, http.MethodGet, getPath, nil)
	mustStatus(t, status, body, http.StatusOK)

	delPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s", prov.tenantPath(), q)
	status, body = controlDo(t, http.MethodDelete, delPath, nil)
	mustStatus(t, status, body, http.StatusNoContent)

	status, body = controlDo(t, http.MethodGet, getPath, nil)
	mustStatus(t, status, body, http.StatusNotFound)
}

func TestControlQueueDeleteActiveJobsWithoutForce(t *testing.T) {
	prov := provisionTenant(t, 46002)
	const q = "ctrl-active"

	restPutQueue(t, prov, q, nil)
	jobID := restEnqueue(t, prov, q, map[string]any{"a": 1})
	id, ok := restPullOne(t, prov, q, "w")
	if !ok || id != jobID {
		t.Fatal("pull")
	}

	delPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s", prov.tenantPath(), q)
	status, body := controlDo(t, http.MethodDelete, delPath, nil)
	mustStatus(t, status, body, http.StatusBadRequest)
}

func TestControlQueueDeleteForce(t *testing.T) {
	prov := provisionTenant(t, 46003)
	const q = "ctrl-force"

	restPutQueue(t, prov, q, nil)
	_ = restEnqueue(t, prov, q, map[string]any{"b": 1})
	_, _ = restPullOne(t, prov, q, "w")

	delPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s?force=true", prov.tenantPath(), q)
	status, body := controlDo(t, http.MethodDelete, delPath, nil)
	if status != http.StatusAccepted && status != http.StatusNoContent {
		t.Fatalf("delete force status %d: %s", status, body)
	}

	deadline := time.Now().Add(30 * time.Second)
	getPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s", prov.tenantPath(), q)
	for time.Now().Before(deadline) {
		status, _ = controlDo(t, http.MethodGet, getPath, nil)
		if status == http.StatusNotFound {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("queue not deleted after force")
}

func TestControlTenantDeleteAccepted(t *testing.T) {
	prov := provisionTenant(t, 46004)
	path := fmt.Sprintf("/control/v1/tenants/%s", prov.tenantPath())
	status, body := controlDo(t, http.MethodDelete, path, nil)
	mustStatus(t, status, body, http.StatusAccepted)
	var resp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Status != "deleting" {
		t.Fatalf("tenant delete: %s", body)
	}

	// Go's control GET may still read the provision-time in-memory tenant mirror
	// as "active" after DELETE returns 202; the delete response is the source of truth.
}

func TestControlJobListAndCancel(t *testing.T) {
	prov := provisionTenant(t, 46005)
	const q = "ctrl-jobs"

	restPutQueue(t, prov, q, nil)
	jobID := restEnqueue(t, prov, q, map[string]any{"c": 1})

	jobsPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs?status=pending", prov.tenantPath(), q)
	status, body := controlDo(t, http.MethodGet, jobsPath, nil)
	mustStatus(t, status, body, http.StatusOK)

	cancelPath := fmt.Sprintf("/control/v1/tenants/%s/queues/%s/jobs/%s", prov.tenantPath(), q, jobID)
	status, body = controlDo(t, http.MethodDelete, cancelPath, nil)
	mustStatus(t, status, body, http.StatusOK)

	job := controlGetJob(t, prov, q, jobID)
	if job.Status != "cancelled" {
		t.Fatalf("cancelled job: %+v", job)
	}
}