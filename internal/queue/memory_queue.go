package queue

import (
	"context"
	"errors"
	"sync"

	"ironflow/internal/job"
)

var ErrQueueClosed = errors.New("queue closed")

type MemoryQueue struct {
	mu     sync.Mutex
	closed bool

	items []job.Job
	notify chan struct{}
}

func NewMemoryQueue() *MemoryQueue {
	return &MemoryQueue{
		items:  make([]job.Job, 0),
		notify: make(chan struct{}, 1),
	}
}

func (q *MemoryQueue) Enqueue(ctx context.Context, j job.Job) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrQueueClosed
	}

	q.items = append(q.items, j)

	// non-blocking notify
	select {
	case q.notify <- struct{}{}:
	default:
	}

	return nil
}

func (q *MemoryQueue) Dequeue(ctx context.Context) (job.Job, error) {
	for {
		q.mu.Lock()

		if q.closed {
			q.mu.Unlock()
			return job.Job{}, ErrQueueClosed
		}

		if len(q.items) > 0 {
			j := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			return j, nil
		}

		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return job.Job{}, ctx.Err()
		case <-q.notify:
		}
	}
}

func (q *MemoryQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *MemoryQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrQueueClosed
	}

	q.closed = true
	close(q.notify)
	return nil
}