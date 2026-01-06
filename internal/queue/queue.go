package queue

import (
	"context"

	"ironflow/internal/job"
)

type Queue interface {
	Enqueue(ctx context.Context, job job.Job) error
	Dequeue(ctx context.Context) (job.Job, error)
	Len() int
	Close() error
}