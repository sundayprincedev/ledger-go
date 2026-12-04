package jobs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/sundayprincedev/ledger/internal/accounts"
	"github.com/sundayprincedev/ledger/internal/constants"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/journal"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

func testWriter(t *testing.T) ledger.Journal {
	t.Helper()

	file := journal.Open(filepath.Join(t.TempDir(), "ledger.log"))
	t.Cleanup(func() { _ = file.Close() })
	return file
}

type fakeJournal struct {
	appendErr    error
	appendCalls  int
	resetCalls   int
	poisonCalls  int
	recoverCalls int
	appendDelay  time.Duration
	recoverErr   error
	lastPayload  []byte
	landed       bool
}

func (f *fakeJournal) Append(payload []byte) error {
	f.appendCalls++
	f.lastPayload = payload
	time.Sleep(f.appendDelay)
	return f.appendErr
}

func (f *fakeJournal) Recover() ([]journal.RawEntry, error) {
	f.recoverCalls++
	if f.recoverErr != nil {
		return nil, f.recoverErr
	}
	if f.landed {
		return []journal.RawEntry{{Timestamp: 1, Payload: f.lastPayload}}, nil
	}
	return nil, nil
}

func (f *fakeJournal) Close() error {
	return nil
}

func (f *fakeJournal) Reset() {
	f.resetCalls++
}

func (f *fakeJournal) Poison() {
	f.poisonCalls++
}

func runJobs(t *testing.T, registry *ledger.IDRegistry, target ledger.Journal, batch ...*Job) []JobResult {
	t.Helper()
	return runJobsWith(t, registry, ledger.NewBalances(), target, batch...)
}

func runJobsWith(t *testing.T, registry *ledger.IDRegistry, balances *ledger.Balances, target ledger.Journal, batch ...*Job) []JobResult {
	t.Helper()

	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, len(batch))
	errCh := make(chan Failure, 2*len(batch))
	resultsCh := make(chan JobResult, len(batch))

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), balances, target))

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

func testIntent() Intent {
	return Intent{
		Type:          OpSingleTransfer,
		FromAccountID: "CUR-001",
		ToAccountID:   "CUR-004",
		CurrencyCode:  "NGN",
		Amount:        60000,
	}
}

func TestWriteWorkRunsThroughPool(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 2)
	errCh := make(chan Failure, 4)
	resultsCh := make(chan JobResult, 2)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))

	first := NewWriteJob(testIntent(), 0)
	second := NewWriteJob(testIntent(), 0)
	if first.ID != second.ID {
		t.Fatalf("same intent produced different job ids: %s vs %s", first.ID, second.ID)
	}

	jobCh <- first
	jobCh <- second
	close(jobCh)
	wr.Wg.Wait()

	firstResult := <-resultsCh
	if !firstResult.Success {
		t.Fatalf("fresh job with zero timeout should succeed, got: %v", firstResult.Err)
	}

	lookup, err := registry.LoadJob(first.ID)
	if err != nil || lookup.State != ledger.StateCompleted {
		t.Fatalf("registry entry should be completed after a successful run, got %v (err: %v)", lookup.State, err)
	}

	if firstResult.Ack == nil || firstResult.Ack.Status != AckCompleted || firstResult.Ack.JobID != first.ID {
		t.Fatalf("a fresh job must be acked as completed, got %+v", firstResult.Ack)
	}

	secondResult := <-resultsCh
	if !secondResult.Success {
		t.Fatalf("a duplicate of a completed job is re-acked, not failed: %v", secondResult.Err)
	}
	if secondResult.Ack == nil || secondResult.Ack.Status != AckAlreadyCompleted || secondResult.Ack.JobID != first.ID {
		t.Fatalf("expected an already_completed ack, got %+v", secondResult.Ack)
	}
}

func TestCompletedDuplicateWritesNothingAndMovesNoBalance(t *testing.T) {
	registry := ledger.NewIDRegistry()
	target := &fakeJournal{}
	balances := ledger.NewBalances()
	balances.Set("CUR-001", "NGN", 1000000)

	first := NewWriteJob(testIntent(), 0)
	second := NewWriteJob(testIntent(), 0)

	jobCh := make(chan *Job, 2)
	errCh := make(chan Failure, 8)
	resultsCh := make(chan JobResult, 2)
	wr := NewWriteWorker(context.Background())
	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), balances, target))
	jobCh <- first
	jobCh <- second
	close(jobCh)
	wr.Wg.Wait()

	after := balances.Get("CUR-001", "NGN")
	if target.appendCalls != 1 {
		t.Fatalf("the journal must be appended once, got %d", target.appendCalls)
	}
	if after != 1000000-testIntent().Amount {
		t.Fatalf("the sender must be debited exactly once, got %d", after)
	}
}

func TestSuccessfulJobAppliesItsEntryToBalancesBeforeCompleting(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	intent := testIntent()
	balances.Set(intent.FromAccountID, intent.CurrencyCode, 1000000)

	job := NewWriteJob(intent, 0)
	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 4)
	resultsCh := make(chan JobResult, 1)
	wr := NewWriteWorker(context.Background())
	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), balances, testWriter(t)))
	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	if result := <-resultsCh; !result.Success {
		t.Fatalf("job failed: %v", result.Err)
	}

	if got := balances.Get(intent.FromAccountID, intent.CurrencyCode); got != 1000000-intent.Amount {
		t.Fatalf("sender: want %d, got %d", 1000000-intent.Amount, got)
	}
	if got := balances.Get(intent.ToAccountID, intent.CurrencyCode); got <= 0 {
		t.Fatalf("receiver must be credited, got %d", got)
	}
}

func TestFailedAppendLeavesBalancesUntouched(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	intent := testIntent()
	balances.Set(intent.FromAccountID, intent.CurrencyCode, 1000000)
	target := &fakeJournal{appendErr: errors.New("disk full")}

	job := NewWriteJob(intent, 0)
	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 4)
	resultsCh := make(chan JobResult, 1)
	wr := NewWriteWorker(context.Background())
	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), balances, target))
	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	if result := <-resultsCh; result.Success {
		t.Fatal("the job must fail")
	}
	if got := balances.Get(intent.FromAccountID, intent.CurrencyCode); got != 1000000 {
		t.Fatalf("a failed append must not touch balances, got %d", got)
	}
}

func TestSuccessfulJobAppendsItsEntryToTheJournal(t *testing.T) {
	registry := ledger.NewIDRegistry()
	target := testWriter(t)
	job := NewWriteJob(testIntent(), 0)

	if result := runJobs(t, registry, target, job)[0]; !result.Success {
		t.Fatalf("expected success, got: %v", result.Err)
	}

	records, err := target.Recover()
	if err != nil {
		t.Fatalf("recovering the journal: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected exactly one journal record, got %d", len(records))
	}

	entry, err := ledger.EntryFromPayload(records[0].Payload, time.Unix(0, records[0].Timestamp))
	if err != nil {
		t.Fatalf("the appended payload must decode and validate: %v", err)
	}
	if entry.ID != job.ID || len(entry.Lines) != 6 {
		t.Fatalf("expected entry %s with 6 lines, got %s with %d", job.ID, entry.ID, len(entry.Lines))
	}

	if state, err := registry.LoadJob(job.ID); err != nil || state.State != ledger.StateCompleted {
		t.Fatalf("a committed job must be completed in the registry, got %+v (err: %v)", state, err)
	}
}

func TestAppendFailureClasses(t *testing.T) {
	diskFull := errors.New("disk full")

	tests := []struct {
		name         string
		appendErr    error
		wantRecovery bool
		wantUnknown  bool
		wantState    JobState
	}{
		{"write failed", &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: diskFull}, true, false, StateFailed},
		{"sync failed", &apperrors.WritePipelineError{Step: apperrors.StepSyncRecord, Err: diskFull}, true, true, StateOutcomePending},
		{"writer already poisoned", apperrors.ErrWriterPoisoned, true, false, StateFailed},
		{"payload too large", apperrors.ErrPayloadTooLarge, false, false, StateFailed},
		{"journal file could not be opened", &apperrors.WritePipelineError{Step: apperrors.StepOpenFile, Err: diskFull}, false, false, StateFailed},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			registry := ledger.NewIDRegistry()
			job := NewWriteJob(testIntent(), 0)

			result := runJobs(t, registry, &fakeJournal{appendErr: tc.appendErr}, job)[0]
			if result.Success {
				t.Fatal("a job whose append failed must not succeed")
			}

			var pipelineErr *apperrors.JobPipelineError
			if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepAppend {
				t.Fatalf("expected an append-step pipeline error, got: %v", result.Err)
			}
			if !errors.Is(result.Err, tc.appendErr) {
				t.Fatalf("the journal's own error must stay reachable, got: %v", result.Err)
			}
			if got := errors.Is(result.Err, apperrors.ErrRecoveryRequired); got != tc.wantRecovery {
				t.Fatalf("recovery required: want %v, got %v", tc.wantRecovery, got)
			}
			if got := errors.Is(result.Err, apperrors.ErrOutcomeUnknown); got != tc.wantUnknown {
				t.Fatalf("outcome unknown: want %v, got %v", tc.wantUnknown, got)
			}
			if got := JobState(job.State.Load()); got != tc.wantState {
				t.Fatalf("job state: want %s, got %s", tc.wantState, got)
			}

			if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
				t.Fatalf("nothing landed, so the claim must be released or resolved to failed, got: %v", err)
			}
		})
	}
}

func TestUnknownOutcomeThatNeverLandedIsResolvedToFailedAndCanBeRetried(t *testing.T) {
	registry := ledger.NewIDRegistry()
	fake := &fakeJournal{appendErr: &apperrors.WritePipelineError{Step: apperrors.StepSyncRecord, Err: errors.New("fsync failed")}}
	first := NewWriteJob(testIntent(), 0)

	results := runJobs(t, registry, fake, first, NewWriteJob(testIntent(), 0))

	if !errors.Is(results[0].Err, apperrors.ErrOutcomeUnknown) {
		t.Fatalf("the first job should report an unknown outcome, got: %v", results[0].Err)
	}
	var failure *apperrors.AppendFailureError
	if !errors.As(results[0].Err, &failure) || !reflect.DeepEqual(failure.ResolvedFailed, []string{first.ID}) {
		t.Fatalf("the failure must record that the job was resolved to failed, got %+v", failure)
	}
	if fake.resetCalls < 1 {
		t.Fatal("the writer must be reset before the resolver reads the journal")
	}
	if len(registry.PendingIDs()) != 0 {
		t.Fatal("nothing may stay pending after resolution")
	}
	if fake.appendCalls != 2 {
		t.Fatalf("the retry is allowed because the entry never landed, got %d appends", fake.appendCalls)
	}
}

func TestUnknownOutcomeThatLandedIsResolvedToCompletedAndAckedWithoutAppendingAgain(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	intent := testIntent()
	balances.Set(intent.FromAccountID, intent.CurrencyCode, 1000000)
	fake := &fakeJournal{appendErr: &apperrors.WritePipelineError{Step: apperrors.StepSyncRecord, Err: errors.New("fsync failed")}, landed: true}
	first := NewWriteJob(intent, 0)

	results := runJobsWith(t, registry, balances, fake, first, NewWriteJob(intent, 0))

	if !results[0].Success || results[0].Ack == nil || results[0].Ack.Status != AckCompleted {
		t.Fatalf("a job whose entry the resolver found must be acked as completed, got %+v", results[0])
	}
	if lookup, _ := registry.LoadJob(first.ID); lookup.State != ledger.StateCompleted {
		t.Fatalf("want completed, got %s", lookup.State)
	}
	if got := balances.Get(intent.FromAccountID, intent.CurrencyCode); got != 1000000-intent.Amount {
		t.Fatalf("the landed entry must be applied once, got %d", got)
	}
	if !results[1].Success || results[1].Ack == nil || results[1].Ack.Status != AckAlreadyCompleted {
		t.Fatalf("the retry must be re-acked as already completed, got %+v", results[1])
	}
	if fake.appendCalls != 1 {
		t.Fatalf("the retry must never reach the journal, got %d appends", fake.appendCalls)
	}
}

func TestInvalidIntentIsRejectedBeforeRegister(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))

	bad := testIntent()
	bad.Type = "transfr"
	job := NewWriteJob(bad, 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success || !errors.Is(result.Err, apperrors.ErrUnknownOpType) {
		t.Fatalf("expected ErrUnknownOpType, got: %+v", result)
	}

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepIntent {
		t.Fatalf("expected an intent-step pipeline error, got: %v", result.Err)
	}

	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a rejected intent must never claim an id, got: %v", err)
	}
}

func TestCurrencyMismatchFailsJobAndReleasesClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))

	wrongCurrency := testIntent()
	wrongCurrency.CurrencyCode = "USD"
	job := NewWriteJob(wrongCurrency, 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success || !errors.Is(result.Err, apperrors.ErrCurrencyMismatch) {
		t.Fatalf("expected ErrCurrencyMismatch, got: %+v", result)
	}

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepCurrency {
		t.Fatalf("expected a currency-step pipeline error, got: %v", result.Err)
	}

	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a job rejected after registering must release its claim, got: %v", err)
	}
}

func crossCurrencyIntent() Intent {
	intent := testIntent()
	intent.ToAccountID = "CUR-005"
	return intent
}

func runOne(t *testing.T, registry *ledger.IDRegistry, store *ledger.AccountStore, balances *ledger.Balances, target ledger.Journal, job *Job) JobResult {
	t.Helper()

	wr := NewWriteWorker(context.Background())
	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 4)
	resultsCh := make(chan JobResult, 1)
	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, store, balances, target))
	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()
	return <-resultsCh
}

func TestCrossCurrencyTransferConvertsAndMovesEachCurrencyOnItsOwn(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	balances.Set("CUR-001", "NGN", 1000000)
	target := testWriter(t)
	job := NewWriteJob(crossCurrencyIntent(), 0)

	result := runOne(t, registry, fxTestStore(t), balances, target, job)

	if !result.Success {
		t.Fatalf("a cross-currency transfer must succeed: %v", result.Err)
	}
	checks := []struct {
		account, currency string
		want              int64
	}{
		{"CUR-001", "NGN", 1000000 - 60000},
		{"HOUSE-NGN", "NGN", 1200},
		{"FX-NGN", "NGN", 58800},
		{"FX-USD", "USD", -39},
		{"CUR-005", "USD", 39},
	}
	for _, c := range checks {
		if got := balances.Get(c.account, c.currency); got != c.want {
			t.Fatalf("%s %s: want %d, got %d", c.account, c.currency, c.want, got)
		}
	}

	records, err := target.Recover()
	if err != nil || len(records) != 1 {
		t.Fatalf("expected one journal record, got %d (err: %v)", len(records), err)
	}
	entry, err := ledger.EntryFromPayload(records[0].Payload, time.Unix(0, records[0].Timestamp))
	if err != nil || len(entry.Lines) != 5 {
		t.Fatalf("the journaled entry must decode, validate and have 5 lines, got %d (err: %v)", len(entry.Lines), err)
	}
}

func TestCrossCurrencyTransferWithoutFXAccountsFailsAtBuildEntryAndReleasesClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	job := NewWriteJob(crossCurrencyIntent(), 0)

	result := runOne(t, registry, testStore(t), ledger.NewBalances(), testWriter(t), job)

	if result.Success || !errors.Is(result.Err, apperrors.ErrNoAccountForKind) {
		t.Fatalf("expected ErrNoAccountForKind, got: %+v", result)
	}
	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepBuildEntry {
		t.Fatalf("expected a build_entry-step pipeline error, got: %v", result.Err)
	}
	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a failed job must release its claim, got: %v", err)
	}
}

func TestUnknownReceiverStillFailsAtTheCurrencyStep(t *testing.T) {
	registry := ledger.NewIDRegistry()
	intent := testIntent()
	intent.ToAccountID = "NOPE-1"
	job := NewWriteJob(intent, 0)

	result := runOne(t, registry, fxTestStore(t), ledger.NewBalances(), testWriter(t), job)

	var pipelineErr *apperrors.JobPipelineError
	if result.Success || !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepCurrency {
		t.Fatalf("an unknown receiver must fail at the currency step, got: %+v", result)
	}
	if !errors.Is(result.Err, apperrors.ErrAccountNotFound) {
		t.Fatalf("expected ErrAccountNotFound, got: %v", result.Err)
	}
}

func TestUnsupportedOpTypeFailsJobAndReleasesClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))

	house := testIntent()
	house.Type = OpHouseTransfer
	job := NewWriteJob(house, 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success || !errors.Is(result.Err, apperrors.ErrOpTypeNotSupported) {
		t.Fatalf("expected ErrOpTypeNotSupported, got: %+v", result)
	}

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepDispatch {
		t.Fatalf("expected a dispatch-step pipeline error, got: %v", result.Err)
	}

	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a job rejected after registering must release its claim, got: %v", err)
	}
}

func TestMissingSuspenseAccountFailsJobAndReleasesClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, ledger.NewAccountStore(), ledger.NewBalances(), testWriter(t)))

	job := NewWriteJob(testIntent(), 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success {
		t.Fatalf("a store with no accounts must not let a job succeed, got: %+v", result)
	}
	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a failed job must release its claim, got: %v", err)
	}
}

func storeWithoutHouse(t *testing.T) *ledger.AccountStore {
	t.Helper()

	store := ledger.NewAccountStore()
	adds := []error{
		store.AddCurrent(&accounts.CurrentAccount{
			Account:  accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "CUR-001", CurrencyCode: "NGN"}},
			Customer: accounts.Customer{Tier: constants.TierTwo},
		}),
		store.AddCurrent(&accounts.CurrentAccount{
			Account:  accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "CUR-004", CurrencyCode: "NGN"}},
			Customer: accounts.Customer{Tier: constants.TierOne},
		}),
		store.AddSuspense(&accounts.Suspense{Account: accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "SUSPENSE-NGN", CurrencyCode: "NGN"}}}),
	}
	for _, err := range adds {
		if err != nil {
			t.Fatalf("seeding store: %v", err)
		}
	}
	return store
}

func TestMissingHouseAccountFailsWhenACutApplies(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, storeWithoutHouse(t), ledger.NewBalances(), testWriter(t)))

	job := NewWriteJob(testIntent(), 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success || !errors.Is(result.Err, apperrors.ErrNoAccountForKind) {
		t.Fatalf("expected ErrNoAccountForKind, got: %+v", result)
	}

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepBuildEntry {
		t.Fatalf("expected a build_entry-step pipeline error, got: %v", result.Err)
	}

	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a failed job must release its claim, got: %v", err)
	}
}

func TestMissingHouseAccountDoesNotMatterBelowTheThreshold(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, storeWithoutHouse(t), ledger.NewBalances(), testWriter(t)))

	small := testIntent()
	small.Amount = constants.HouseFeeThreshold
	job := NewWriteJob(small, 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if !result.Success {
		t.Fatalf("no house cut applies at the threshold, so a missing house account must not matter, got: %v", result.Err)
	}
}

func TestWriteWorkRejectsWrongPayload(t *testing.T) {
	wr := NewWriteWorker(context.Background())
	work := wr.WriteWork(ledger.NewIDRegistry(), testStore(t), ledger.NewBalances(), testWriter(t))

	bad := &Job{ID: "bad", Payload: "not an intent", Timeout: time.Second}
	err := work(context.Background(), bad)
	if !errors.Is(err, apperrors.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload, got: %v", err)
	}
}

func TestJobTimeoutFallsBackToDefault(t *testing.T) {
	job := &Job{}
	if job.timeout() != DefaultJobTimeout {
		t.Fatalf("zero timeout should fall back to default, got %s", job.timeout())
	}

	job.Timeout = time.Second
	if job.timeout() != time.Second {
		t.Fatalf("explicit timeout should be kept, got %s", job.timeout())
	}
}

type tearingJournal struct {
	*journal.FileJournal
	path     string
	tearNext bool
}

func (j *tearingJournal) Append(payload []byte) error {
	if !j.tearNext {
		return j.FileJournal.Append(payload)
	}
	j.tearNext = false

	f, err := os.OpenFile(j.path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write([]byte("torn-half-record")); err != nil {
		return err
	}
	return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: errors.New("short write")}
}

func TestFailedWriteLeavesNoTornRecordBehindForTheNextAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.log")
	target := &tearingJournal{FileJournal: journal.Open(path), path: path, tearNext: true}
	t.Cleanup(func() { _ = target.Close() })

	next := testIntent()
	next.Amount++

	results := runJobs(t, ledger.NewIDRegistry(), target, NewWriteJob(testIntent(), 0), NewWriteJob(next, 0))

	if results[0].Success {
		t.Fatal("the torn write must fail its job")
	}
	if !results[1].Success {
		t.Fatalf("the next job must write cleanly after the failure, got: %v", results[1].Err)
	}

	entries, err := journal.RecoverAndClean(path)
	if err != nil {
		t.Fatalf("the journal must stay recoverable after a failed write: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected only the second job's record, got %d", len(entries))
	}
}

func TestFailedRecoveryPoisonsTheWriterSoNothingAppendsAfterATornTail(t *testing.T) {
	fake := &fakeJournal{
		appendErr:  &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: errors.New("short write")},
		recoverErr: errors.New("disk unreadable"),
	}

	result := runJobs(t, ledger.NewIDRegistry(), fake, NewWriteJob(testIntent(), 0))[0]

	if result.Success {
		t.Fatal("the job must fail")
	}
	if fake.resetCalls != 1 || fake.poisonCalls != 1 {
		t.Fatalf("the writer is reset, and poisoned because recovery failed: %d resets, %d poisons", fake.resetCalls, fake.poisonCalls)
	}
	var failure *apperrors.AppendFailureError
	if !errors.As(result.Err, &failure) || failure.ResolverErr == nil {
		t.Fatalf("the failed recovery must be reported, got %v", result.Err)
	}
	var resolveErr *apperrors.ResolvePipelineError
	if !errors.As(failure.ResolverErr, &resolveErr) || resolveErr.Step != apperrors.ResolveStepRecover {
		t.Fatalf("expected a recover-step error, got %v", failure.ResolverErr)
	}
}

func TestSuccessfulRecoveryDoesNotPoisonTheWriter(t *testing.T) {
	fake := &fakeJournal{appendErr: &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: errors.New("short write")}}

	runJobs(t, ledger.NewIDRegistry(), fake, NewWriteJob(testIntent(), 0))

	if fake.resetCalls != 1 || fake.poisonCalls != 0 {
		t.Fatalf("a clean recovery resets and does not poison: %d resets, %d poisons", fake.resetCalls, fake.poisonCalls)
	}
}

func TestEveryJobFirstSettlesAnyPendingJobs(t *testing.T) {
	registry := pendingRegistry(t, "ghost")
	fake := &fakeJournal{}

	result := runJobs(t, registry, fake, NewWriteJob(testIntent(), 0))[0]

	if !result.Success {
		t.Fatalf("the job must run after the resolver settles the pending one: %v", result.Err)
	}
	if len(registry.PendingIDs()) != 0 {
		t.Fatal("the pending job must be settled before the new job runs")
	}
	if _, err := registry.LoadJob("ghost"); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a pending job that never landed must be released, got %v", err)
	}
}

func TestJobsDoNotReadTheJournalWhenNothingIsPending(t *testing.T) {
	fake := &fakeJournal{}

	runJobs(t, ledger.NewIDRegistry(), fake, NewWriteJob(testIntent(), 0))

	if fake.recoverCalls != 0 {
		t.Fatalf("with nothing pending the journal must not be read, got %d reads", fake.recoverCalls)
	}
}

func TestJobFailsAtResolveWithoutAppendingWhenPendingJobsCannotBeSettled(t *testing.T) {
	registry := pendingRegistry(t, "ghost")
	fake := &fakeJournal{recoverErr: errors.New("disk unreadable")}

	result := runJobs(t, registry, fake, NewWriteJob(testIntent(), 0))[0]

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepResolve {
		t.Fatalf("expected a resolve-step error, got %v", result.Err)
	}
	if fake.appendCalls != 0 {
		t.Fatalf("nothing may be appended while the ledger is unsettled, got %d appends", fake.appendCalls)
	}
	if fake.poisonCalls != 0 || fake.resetCalls != 0 {
		t.Fatal("a failed resolver must not touch the writer")
	}
}

func TestCancelledContextSkipsRecoveryButStillMarksTheJobPending(t *testing.T) {
	registry := ledger.NewIDRegistry()
	fake := &fakeJournal{
		appendErr:   &apperrors.WritePipelineError{Step: apperrors.StepSyncRecord, Err: errors.New("fsync failed")},
		appendDelay: 80 * time.Millisecond,
	}
	job := NewWriteJob(testIntent(), 20*time.Millisecond)

	result := runJobs(t, registry, fake, job)[0]

	var failure *apperrors.AppendFailureError
	if !errors.As(result.Err, &failure) {
		t.Fatalf("expected an append failure, got %v", result.Err)
	}
	var resolveErr *apperrors.ResolvePipelineError
	if !errors.As(failure.ResolverErr, &resolveErr) || resolveErr.Step != apperrors.ResolveStepContext {
		t.Fatalf("expected a context-step resolver error, got %v", failure.ResolverErr)
	}
	if fake.resetCalls != 0 || fake.recoverCalls != 0 {
		t.Fatalf("a cancelled job must not start recovery: %d resets, %d recovers", fake.resetCalls, fake.recoverCalls)
	}
	if !reflect.DeepEqual(registry.PendingIDs(), []string{job.ID}) {
		t.Fatalf("the unknown outcome must still be recorded as pending, got %v", registry.PendingIDs())
	}

	fake.appendErr = nil
	fake.appendDelay = 0
	next := runJobs(t, registry, fake, NewWriteJob(testIntent(), 0))[0]

	if !next.Success {
		t.Fatalf("the next job must settle the leftover pending job and then write: %v", next.Err)
	}
	if len(registry.PendingIDs()) != 0 {
		t.Fatal("the leftover pending job must be settled by the next job")
	}
}

func bulkIntent(amount int64, recipients ...Recipient) Intent {
	return Intent{Type: OpBulkTransfer, FromAccountID: "CUR-001", CurrencyCode: "NGN", Amount: amount, Recipients: recipients}
}

func TestBulkTransferPaysWhoPassesAndReportsWhoWasSkipped(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	balances.Set("CUR-001", "NGN", 1000000)
	job := NewWriteJob(bulkIntent(400000, Recipient{AccountID: "CUR-004", Weight: 600}, Recipient{AccountID: "CUR-003", Weight: 400}), 0)

	result := runOne(t, registry, testStore(t), balances, testWriter(t), job)

	if !result.Success {
		t.Fatalf("a bulk transfer with a payable receiver must succeed: %v", result.Err)
	}
	if want := []SkippedRecipient{{Index: 0, AccountID: "CUR-004", Share: 240000}}; !reflect.DeepEqual(result.Ack.Skipped, want) {
		t.Fatalf("the ack must list the skipped receiver: want %+v, got %+v", want, result.Ack.Skipped)
	}
	if got := balances.Get("CUR-001", "NGN"); got != 1000000-160000 {
		t.Fatalf("the sender is debited only what was paid, got %d", got)
	}
	if got := balances.Get("CUR-003", "NGN"); got != 160000 {
		t.Fatalf("the payable receiver must get their share, got %d", got)
	}
	if got := balances.Get("CUR-004", "NGN"); got != 0 {
		t.Fatalf("the skipped receiver must get nothing, got %d", got)
	}
	if got := balances.Get("SUSPENSE-NGN", "NGN"); got != 0 {
		t.Fatalf("suspense must net to zero, got %d", got)
	}
}

func TestBulkTransferWhereNoReceiverPassesFailsAtKYCAndReleasesTheClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	balances.Set("CUR-001", "NGN", 1000000)
	job := NewWriteJob(bulkIntent(500000, Recipient{AccountID: "CUR-004", Weight: 500}, Recipient{AccountID: "CUR-004", Weight: 500}), 0)

	result := runOne(t, registry, testStore(t), balances, testWriter(t), job)

	var pipelineErr *apperrors.JobPipelineError
	if result.Success || !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepKYC {
		t.Fatalf("expected a kyc-step failure, got %+v", result)
	}
	if !errors.Is(result.Err, apperrors.ErrNoRecipientPassedKYC) {
		t.Fatalf("expected ErrNoRecipientPassedKYC, got %v", result.Err)
	}
	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a failed job must release its claim, got %v", err)
	}
	if got := balances.Get("CUR-001", "NGN"); got != 1000000 {
		t.Fatalf("nothing may be debited, got %d", got)
	}
}

func TestBulkTransferToAReceiverInAnotherCurrencyFailsAtTheCurrencyStep(t *testing.T) {
	registry := ledger.NewIDRegistry()
	job := NewWriteJob(bulkIntent(100000, Recipient{AccountID: "CUR-004", Weight: 500}, Recipient{AccountID: "CUR-005", Weight: 500}), 0)

	result := runOne(t, registry, testStore(t), ledger.NewBalances(), testWriter(t), job)

	var pipelineErr *apperrors.JobPipelineError
	if result.Success || !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepCurrency {
		t.Fatalf("expected a currency-step failure, got %+v", result)
	}
	if !errors.Is(result.Err, apperrors.ErrCurrencyMismatch) {
		t.Fatalf("expected ErrCurrencyMismatch, got %v", result.Err)
	}
	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a failed job must release its claim, got %v", err)
	}
}

func TestBulkTransferRetryIsReAckedWithoutPayingAgain(t *testing.T) {
	registry := ledger.NewIDRegistry()
	balances := ledger.NewBalances()
	balances.Set("CUR-001", "NGN", 1000000)
	intent := bulkIntent(400000, Recipient{AccountID: "CUR-004", Weight: 600}, Recipient{AccountID: "CUR-003", Weight: 400})
	store := testStore(t)
	target := testWriter(t)

	runOne(t, registry, store, balances, target, NewWriteJob(intent, 0))
	retry := runOne(t, registry, store, balances, target, NewWriteJob(intent, 0))

	if !retry.Success || retry.Ack.Status != AckAlreadyCompleted {
		t.Fatalf("the retry must be re-acked as already completed, got %+v", retry)
	}
	if got := balances.Get("CUR-003", "NGN"); got != 160000 {
		t.Fatalf("the receiver must be paid once, got %d", got)
	}
}
