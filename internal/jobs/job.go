package jobs

import (
	"sync/atomic"
	"time"
)

type JobState int32

const (
	StatePending JobState = iota
	StateRunning
	StateOutcomePending
	StateCommitted
	StateCompleted
	StateFailed
	StateCanceled
)

func (s JobState) String() string {
	switch s {
	case StatePending:
		return "pending"
	case StateRunning:
		return "running"
	case StateOutcomePending:
		return "outcome_pending"
	case StateCommitted:
		return "committed"
	case StateCompleted:
		return "completed"
	case StateFailed:
		return "failed"
	case StateCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

const DefaultJobTimeout = 5 * time.Second

type Job struct {
	ID        string
	Payload   any
	Timeout   time.Duration
	State     atomic.Int32
	Result    []byte
	Ack       *Ack
	Err       error
	CreatedAt time.Time
	UpdatedAt atomic.Int64
}

func (j *Job) timeout() time.Duration {
	if j.Timeout <= 0 {
		return DefaultJobTimeout
	}
	return j.Timeout
}

type Failure struct {
	JobID   string
	Payload any
	Err     error
}

func newFailure(job *Job, err error) Failure {
	return Failure{JobID: job.ID, Payload: job.Payload, Err: err}
}

type JobResult struct {
	JobID   string
	Success bool
	Ack     *Ack
	Err     error
}

func (s JobState) isTerminal() bool {
	return s == StateCompleted || s == StateFailed || s == StateCanceled
}

func (j *Job) Transition(to JobState) bool {
	for {
		current := JobState(j.State.Load())
		if current.isTerminal() || current >= to {
			return false
		}
		if j.State.CompareAndSwap(int32(current), int32(to)) {
			j.UpdatedAt.Store(time.Now().UnixNano())
			return true
		}
	}
}
