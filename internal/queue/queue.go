package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrNotStarted         = errors.New("queue is not started")
	ErrAlreadyStarted     = errors.New("queue is already started")
	ErrStopped            = errors.New("queue is stopped")
	ErrInvalidWorkerCount = errors.New("worker count must be positive")
	ErrInvalidMaxAttempts = errors.New("max attempts must be positive")
	ErrInvalidBackoff     = errors.New("invalid retyr backoff")
)

type Queue struct {
	jobs    chan Job
	handler Handler
	wg      sync.WaitGroup
	mu      sync.Mutex

	started bool
	stopped bool
}

func (job Job) validate() error {
	if job.MaxAttempts < 1 {
		return ErrInvalidMaxAttempts
	}

	if job.MaxAttempts > 1 {
		if job.InitialBackoff <= 0 {
			return ErrInvalidBackoff
		}
	}

	if job.MaxBackoff < job.InitialBackoff {
		return ErrInvalidBackoff
	}

	return nil
}

func New(capacity int, handler Handler) *Queue {
	if capacity <= 0 {
		panic("capacity must be positive")
	}

	if handler == nil {
		panic("handler must not be nil")
	}

	ch := make(chan Job, capacity)

	return &Queue{
		jobs:    ch,
		handler: handler,
	}
}

func (q *Queue) Start(workerCount int) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if workerCount <= 0 {
		return ErrInvalidWorkerCount
	}

	if q.stopped {
		return ErrStopped
	}

	if q.started {
		return ErrAlreadyStarted
	}

	q.started = true
	q.wg.Add(workerCount)

	for id := 1; id <= workerCount; id++ {
		go func(workerID int) {
			defer q.wg.Done()

			q.worker(workerID)
		}(id)
	}

	return nil
}

func (q *Queue) Submit(job Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.stopped {
		return ErrStopped
	}

	if !q.started {
		return ErrNotStarted
	}

	err := job.validate()

	if err != nil {
		return err
	}

	q.jobs <- job

	return nil
}

func (q *Queue) Stop() {
	q.mu.Lock()

	if !q.stopped {
		q.stopped = true
		close(q.jobs)
	}

	q.mu.Unlock()

	q.wg.Wait()
}

func (q *Queue) worker(id int) {
	for job := range q.jobs {
		err := q.executeWithRetry(job)

		if err != nil {
			fmt.Printf("worker %d failed %s: %v\n", id, job.ID, err)
			continue
		}

		fmt.Printf("worker %d completed %s\n", id, job.ID)
	}
}

func (q *Queue) executeAttempt(job Job) (err error) {
	ctx := context.Background()

	if job.Timeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, job.Timeout)

		defer cancel()
	}

	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("job %s: handler panic: %v", job.ID, recovered)
		}
	}()

	return q.handler(ctx, job)
}

func (q *Queue) executeWithRetry(job Job) error {
	delay := job.InitialBackoff

	var lastErr error

	if job.MaxAttempts < 1 {
		return errors.New("maximum attempts must be more than 0")
	}

	for attempt := 1; attempt <= job.MaxAttempts; attempt++ {
		job.Attempt = attempt

		err := q.executeAttempt(job)

		lastErr = err

		if err == nil {
			return nil
		}

		if attempt < job.MaxAttempts {
			fmt.Printf("job %s attempt %d failed: %v; retrying in %s\n", job.ID, attempt, err, delay)

			timer := time.NewTimer(delay)

			<-timer.C

			if delay >= job.MaxBackoff/2 {
				delay = job.MaxBackoff
			} else {
				delay = delay * 2
			}
		} else {
			lastErr = fmt.Errorf("job %s failed after %d attempts: %w", job.ID, attempt, err)
		}
	}

	return lastErr
}
