package jobs

import (
	"errors"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
)

type Tracer interface {
	JobStarted(jobID string, intent Intent)
	StepDone(jobID string, step apperrors.PipelineStep, note string)
	StepFailed(jobID string, step apperrors.PipelineStep, err error)
}

type stepReport func(step apperrors.PipelineStep, note string)

func (wr *WriteWorker) reporter(jobID string) stepReport {
	if wr.Tracer == nil {
		return func(apperrors.PipelineStep, string) {}
	}
	return func(step apperrors.PipelineStep, note string) {
		wr.Tracer.StepDone(jobID, step, note)
	}
}

func (wr *WriteWorker) traceStart(jobID string, intent Intent) {
	if wr.Tracer != nil {
		wr.Tracer.JobStarted(jobID, intent)
	}
}

func (wr *WriteWorker) traceFailure(jobID string, err error) {
	if wr.Tracer == nil {
		return
	}
	var pipelineErr *apperrors.JobPipelineError
	if errors.As(err, &pipelineErr) {
		wr.Tracer.StepFailed(jobID, pipelineErr.Step, pipelineErr.Err)
	}
}
