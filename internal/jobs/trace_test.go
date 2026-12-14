package jobs

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

type recordingTracer struct {
	mu      sync.Mutex
	started []string
	steps   []apperrors.PipelineStep
	notes   []string
	failed  []apperrors.PipelineStep
	errs    []error
}

func (r *recordingTracer) JobStarted(jobID string, intent Intent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started = append(r.started, jobID)
}

func (r *recordingTracer) StepDone(jobID string, step apperrors.PipelineStep, note string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.steps = append(r.steps, step)
	r.notes = append(r.notes, note)
}

func (r *recordingTracer) StepFailed(jobID string, step apperrors.PipelineStep, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed = append(r.failed, step)
	r.errs = append(r.errs, err)
}

func runTraced(t *testing.T, tracer Tracer, registry *ledger.IDRegistry, batch ...*Job) []JobResult {
	t.Helper()

	wr := NewWriteWorker(context.Background())
	wr.Tracer = tracer

	jobCh := make(chan *Job, len(batch))
	errCh := make(chan Failure, 4*len(batch))
	resultsCh := make(chan JobResult, len(batch))

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))
	for _, job := range batch {
		jobCh <- job
	}
	close(jobCh)
	wr.Wg.Wait()

	results := make([]JobResult, 0, len(batch))
	for range batch {
		results = append(results, <-resultsCh)
	}
	return results
}

func TestTracerSeesEveryStepOfAPaidJob(t *testing.T) {
	tracer := &recordingTracer{}
	job := NewWriteJob(testIntent(), 0)

	results := runTraced(t, tracer, ledger.NewIDRegistry(), job)
	if !results[0].Success {
		t.Fatalf("job should succeed: %v", results[0].Err)
	}

	want := []apperrors.PipelineStep{
		apperrors.PipelineStepIntent,
		apperrors.PipelineStepRegister,
		apperrors.PipelineStepCurrency,
		apperrors.PipelineStepKYC,
		apperrors.PipelineStepSplit,
		apperrors.PipelineStepBuildEntry,
		apperrors.PipelineStepValidateEntry,
		apperrors.PipelineStepMarshal,
		apperrors.PipelineStepAppend,
		apperrors.PipelineStepApply,
		apperrors.PipelineStepComplete,
	}
	if !reflect.DeepEqual(tracer.steps, want) {
		t.Fatalf("steps:\n got %v\nwant %v", tracer.steps, want)
	}
	if !reflect.DeepEqual(tracer.started, []string{job.ID}) {
		t.Fatalf("started = %v, want the one job", tracer.started)
	}
	if len(tracer.failed) != 0 {
		t.Fatalf("no step should fail, got %v", tracer.failed)
	}
	if tracer.notes[4] != "house 1200, receiver 58800" {
		t.Fatalf("split note = %q", tracer.notes[4])
	}
}

func TestTracerSeesTheStepThatFailed(t *testing.T) {
	tracer := &recordingTracer{}
	intent := testIntent()
	intent.FromAccountID = "CUR-004"
	intent.ToAccountID = "CUR-001"

	results := runTraced(t, tracer, ledger.NewIDRegistry(), NewWriteJob(intent, 0))
	if results[0].Success {
		t.Fatal("a tier one sender over the send limit should fail")
	}

	if !reflect.DeepEqual(tracer.failed, []apperrors.PipelineStep{apperrors.PipelineStepKYC}) {
		t.Fatalf("failed steps = %v, want [kyc]", tracer.failed)
	}
	var limitErr *apperrors.LimitError
	if !errors.As(tracer.errs[0], &limitErr) {
		t.Fatalf("the failure should carry the cause, got %T: %v", tracer.errs[0], tracer.errs[0])
	}
	for _, step := range tracer.steps {
		if step == apperrors.PipelineStepKYC || step == apperrors.PipelineStepAppend {
			t.Fatalf("no step at or after kyc should be reported as done, got %v", tracer.steps)
		}
	}
}

func TestTracerSeesAReAckStopAtRegister(t *testing.T) {
	tracer := &recordingTracer{}
	registry := ledger.NewIDRegistry()

	runTraced(t, tracer, registry, NewWriteJob(testIntent(), 0))
	tracer.steps, tracer.notes = nil, nil

	results := runTraced(t, tracer, registry, NewWriteJob(testIntent(), 0))
	if !results[0].Success || results[0].Ack.Status != AckAlreadyCompleted {
		t.Fatalf("the second run should be re-acked: %+v", results[0])
	}

	want := []apperrors.PipelineStep{apperrors.PipelineStepIntent, apperrors.PipelineStepRegister}
	if !reflect.DeepEqual(tracer.steps, want) {
		t.Fatalf("steps = %v, want %v", tracer.steps, want)
	}
	if tracer.notes[1] != "already completed" {
		t.Fatalf("register note = %q", tracer.notes[1])
	}
}
