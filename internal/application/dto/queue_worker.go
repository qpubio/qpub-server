package dto

import (
	"encoding/json"
	"time"

	domainWorker "github.com/qpubio/qpub-server/internal/domain/queue/worker"
	"github.com/qpubio/qpub-server/internal/shared/id"
)

// WorkerDTO is the REST/control representation of a registered external worker.
// ProjectID is the external hash PublicID (same encoding as tenants/projects).
type WorkerDTO struct {
	ID         id.ULID   `json:"id"`
	ProjectID  id.Hash   `json:"project_id"`
	Name       string    `json:"name"`
	Queues     []string  `json:"queues"`
	LastSeenAt time.Time `json:"last_seen_at"`
	Stale      bool      `json:"stale"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func ToWorkerDTO(w domainWorker.Worker, staleAfter time.Duration) WorkerDTO {
	stale := false
	if staleAfter > 0 {
		stale = time.Since(w.LastSeenAt) > staleAfter
	}
	return WorkerDTO{
		ID:         w.ID,
		ProjectID:  id.HashID(w.ProjectID),
		Name:       w.Name,
		Queues:     decodeWorkerQueues(w.Queues),
		LastSeenAt: w.LastSeenAt,
		Stale:      stale,
		CreatedAt:  w.CreatedAt,
		UpdatedAt:  w.UpdatedAt,
	}
}

// WorkersResponse wraps a list of workers.
type WorkersResponse struct {
	Workers    []WorkerDTO    `json:"workers"`
	Pagination *PaginationDTO `json:"pagination,omitempty"`
}

func ToWorkersDTO(workers []domainWorker.Worker, staleAfter time.Duration) []WorkerDTO {
	out := make([]WorkerDTO, len(workers))
	for i, w := range workers {
		out[i] = ToWorkerDTO(w, staleAfter)
	}
	return out
}

func decodeWorkerQueues(raw string) []string {
	if raw == "" {
		return []string{}
	}
	var queues []string
	if err := json.Unmarshal([]byte(raw), &queues); err != nil {
		return []string{}
	}
	return queues
}
