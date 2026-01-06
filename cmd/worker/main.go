package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ironflow/internal/job"
	"ironflow/internal/queue"
	"ironflow/internal/worker"
)

func main() {
	q := queue.NewMemoryQueue()

	handlers := map[string]worker.Handler{
		"print": func(ctx context.Context, j job.Job) error {
			log.Printf("job %s payload=%v\n", j.ID, j.Payload)
			return nil
		},
	}

	pool := worker.NewPool(q, 4, handlers)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool.Start(ctx)

	log.Println("worker started")

	<-ctx.Done()

	log.Println("worker shutting down")

	_ = q.Close()
	pool.Wait()

	time.Sleep(500 * time.Millisecond)
}