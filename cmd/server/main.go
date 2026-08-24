package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"example.com/gopherqueue/internal/queue"
)

func main() {
	handler := func(ctx context.Context, job queue.Job) error {
		processingTime := 100 * time.Millisecond

		if job.ID == "job-4" {
			panic("simulate handler bug")
		}

		if job.ID == "job-3" {
			processingTime = 500 * time.Millisecond
		}

		if job.ID == "job-2" && job.Attempt < 3 {
			return fmt.Errorf(
				"temporary failure on attempt %d",
				job.Attempt,
			)
		}

		timer := time.NewTimer(processingTime)

		defer timer.Stop()

		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	q := queue.New(10, handler)

	if err := q.Start(3); err != nil {
		log.Fatal(err)
	}

	for i := 1; i <= 5; i++ {
		timeout := time.Second
		maxAttempts := 3

		if i == 3 {
			timeout = 200 * time.Millisecond
		}

		if i == 4 {
			maxAttempts = 1
		}

		job := queue.Job{
			ID:             fmt.Sprintf("job-%d", i),
			Payload:        fmt.Sprintf("send job-%d payload", i),
			CreatedAt:      time.Now(),
			Timeout:        timeout,
			MaxAttempts:    maxAttempts,
			InitialBackoff: 100 * time.Millisecond,
			MaxBackoff:     400 * time.Millisecond,
		}

		if err := q.Submit(job); err != nil {
			log.Printf("submit %s: %v", job.ID, err)
		}
	}

	q.Stop()
}
