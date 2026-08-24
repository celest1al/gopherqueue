package queue

import "time"

type Job struct {
	ID             string
	Payload        string
	CreatedAt      time.Time
	Timeout        time.Duration
	MaxAttempts    int
	Attempt        int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}
