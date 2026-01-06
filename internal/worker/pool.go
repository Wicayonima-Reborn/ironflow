package worker

import (
	"context"
	"sync"

	"ironflow/internal/job"
	"ironflow/internal/queue"
)

type Handler func(context.Context, job.Job) error

type Pool struct {
	queue    queue.Queue
	handlers map[string]Handler

	workers int
	wg      sync.WaitGroup
}

func NewPool(
	q queue.Queue,
	workers int,
	handlers map[string]Handler,
) *Pool {
	return &Pool{
		queue:    q,
		workers: workers,
		handlers: handlers,
	}
}

func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker(ctx)
	}
}

func (p *Pool) worker(ctx context.Context) {
	defer p.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		j, err := p.queue.Dequeue(ctx)
		if err != nil {
			return
		}

		handler, ok := p.handlers[j.Type]
		if !ok {
			continue
		}

		_ = handler(ctx, j)
	}
}

func (p *Pool) Wait() {
	p.wg.Wait()
}