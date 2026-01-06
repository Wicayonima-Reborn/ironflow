package job

import (
	"time"

	"github.com/google/uuid"
)

type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusDead      Status = "dead"
)

type Job struct {
	ID        string            `json:"id"`
	Type      string            `json:"type"`
	Payload   map[string]any    `json:"payload"`
	Status    Status            `json:"status"`
	Retry     int               `json:"retry"`
	MaxRetry  int               `json:"max_retry"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at"`
}

func New(
	jobType string,
	payload map[string]any,
	maxRetry int,
) Job {
	now := time.Now().UTC()

	return Job{
		ID:        uuid.NewString(),
		Type:      jobType,
		Payload:   payload,
		Status:    StatusPending,
		Retry:     0,
		MaxRetry:  maxRetry,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

func (j Job) CanRetry() bool {
	return j.Retry < j.MaxRetry
}

func (j Job) WithStatus(status Status) Job {
	j.Status = status
	j.UpdatedAt = time.Now().UTC()
	return j
}

func (j Job) IncrementRetry() Job {
	j.Retry++
	j.UpdatedAt = time.Now().UTC()
	return j
}