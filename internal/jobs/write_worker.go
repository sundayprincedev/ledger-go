package jobs

import (
	"context"
	"errors"
	"slices"
	"strconv"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/ledger"
	"github.com/sundayprincedev/ledger/internal/money"
)

type WriteWorker struct {
	*WorkerPool
	Tracer Tracer
}

func NewWriteWorker(parent context.Context) *WriteWorker {
	return &WriteWorker{WorkerPool: NewWorkerPool(parent)}
}

func (wr *WriteWorker) WriteWork(registry *ledger.IDRegistry, store *ledger.AccountStore, balances *ledger.Balances, writer ledger.Journal) WorkFunc {
	return func(ctx context.Context, job *Job) error {
		intent, ok := job.Payload.(Intent)
		if !ok {
			return apperrors.NewWorkerJobError(job.ID, "invalid payload", apperrors.ErrInvalidPayload)
		}
		wr.traceStart(job.ID, intent)
		ack, err := wr.StartWritePipeline(ctx, registry, store, balances, writer, job.ID, intent)
		if err != nil {
			wr.traceFailure(job.ID, err)
			return err
		}
		job.Ack = &ack
		return nil
	}
}

func (wr *WriteWorker) StartWritePipeline(ctx context.Context, IDRegistry *ledger.IDRegistry, AccountRegistry *ledger.AccountStore, Balances *ledger.Balances, Writer ledger.Journal, jobID string, intent Intent) (Ack, error) {
	var claimed bool

	defer func() {
		if claimed {
			_ = IDRegistry.Release(jobID)
		}
	}()

	pipelineCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	report := wr.reporter(jobID)

	if err := intent.Validate(); err != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepIntent, Err: err}
	}
	report(apperrors.PipelineStepIntent, "valid")

	if len(IDRegistry.PendingIDs()) > 0 {
		resolved, resolverErr := StartResolverPipeline(pipelineCtx, Writer, IDRegistry, Balances)
		if resolverErr != nil {
			return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepResolve, Err: resolverErr}
		}
		report(apperrors.PipelineStepResolve, strconv.Itoa(len(resolved.Completed))+" completed, "+strconv.Itoa(len(resolved.Failed))+" failed")
	}

	if err := checkContext(pipelineCtx, jobID, apperrors.PipelineStepRegister); err != nil {
		return Ack{}, err
	}

	RegisterResult, RegisterErr := IDRegistry.Register(jobID)
	if RegisterErr != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepRegister, Err: RegisterErr}
	}

	if !RegisterResult.New {
		switch RegisterResult.State {
		case ledger.StateCompleted:
			report(apperrors.PipelineStepRegister, "already completed")
			return newAck(jobID, AckAlreadyCompleted), nil
		case ledger.StatePending:
			return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepRegister, Err: apperrors.ErrJobOutcomePending}
		case ledger.StateInFlight:
			return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepRegister, Err: apperrors.ErrJobAlreadyInFlight}
		default:
			return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepRegister, Err: apperrors.ErrJobStateCorrupted}
		}
	}

	claimed = true
	report(apperrors.PipelineStepRegister, "claimed")

	var mainEntry ledger.Entry
	var skipped []SkippedRecipient
	var prepareErr error
	switch intent.Type {
	case OpSingleTransfer:
		mainEntry, prepareErr = prepareSingle(pipelineCtx, AccountRegistry, jobID, intent, report)
	case OpBulkTransfer:
		mainEntry, skipped, prepareErr = prepareBulk(pipelineCtx, AccountRegistry, jobID, intent, report)
	default:
		return Ack{}, &apperrors.JobPipelineError{
			JobID: jobID,
			Step:  apperrors.PipelineStepDispatch,
			Err:   &apperrors.UnsupportedOpTypeError{Type: string(intent.Type)},
		}
	}
	if prepareErr != nil {
		return Ack{}, prepareErr
	}

	report(apperrors.PipelineStepBuildEntry, strconv.Itoa(len(mainEntry.Lines))+" lines")

	if entryValidationErr := mainEntry.Validate(); entryValidationErr != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepValidateEntry, Err: entryValidationErr}
	}
	report(apperrors.PipelineStepValidateEntry, "balanced")

	if err := checkContext(pipelineCtx, jobID, apperrors.PipelineStepMarshal); err != nil {
		return Ack{}, err
	}

	payload, marshalErr := mainEntry.Marshal()
	if marshalErr != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepMarshal, Err: marshalErr}
	}
	report(apperrors.PipelineStepMarshal, strconv.Itoa(len(payload))+" bytes")

	if err := checkContext(pipelineCtx, jobID, apperrors.PipelineStepAppend); err != nil {
		return Ack{}, err
	}

	if appendError := Writer.Append(payload); appendError != nil {
		recoveryRequired, outcomeUnknown := classifyAppendError(appendError)
		failure := &apperrors.AppendFailureError{
			Err:              appendError,
			RecoveryRequired: recoveryRequired,
			OutcomeUnknown:   outcomeUnknown,
		}

		if outcomeUnknown {
			claimed = false
			_ = IDRegistry.MarkPending(jobID)
		}

		if recoveryRequired {
			if ctxErr := checkResolveContext(pipelineCtx, -1); ctxErr != nil {
				failure.ResolverErr = ctxErr
				return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepAppend, Err: failure}
			}

			Writer.Reset()

			if _, recoverErr := Writer.Recover(); recoverErr != nil {
				Writer.Poison()
				failure.ResolverErr = &apperrors.ResolvePipelineError{Step: apperrors.ResolveStepRecover, Index: -1, Err: recoverErr}
				return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepAppend, Err: failure}
			}

			if ctxErr := checkResolveContext(pipelineCtx, -1); ctxErr != nil {
				failure.ResolverErr = ctxErr
				return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepAppend, Err: failure}
			}

			resolverResult, resolverErr := StartResolverPipeline(pipelineCtx, Writer, IDRegistry, Balances)
			failure.ResolvedCompleted = resolverResult.Completed
			failure.ResolvedFailed = resolverResult.Failed
			failure.ResolverErr = resolverErr

			if slices.Contains(resolverResult.Completed, jobID) {
				report(apperrors.PipelineStepAppend, "outcome unknown, resolver found the entry in the journal")
				return newAck(jobID, AckCompleted), nil
			}
		}

		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepAppend, Err: failure}
	}

	claimed = false
	report(apperrors.PipelineStepAppend, "written and synced")

	if err := Balances.Apply(mainEntry); err != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepApply, Err: err}
	}
	report(apperrors.PipelineStepApply, "balances updated")

	if err := IDRegistry.Complete(jobID); err != nil {
		return Ack{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepComplete, Err: err}
	}
	report(apperrors.PipelineStepComplete, "completed")

	ack := newAck(jobID, AckCompleted)
	ack.Skipped = skipped
	return ack, nil
}

func prepareSingle(ctx context.Context, store *ledger.AccountStore, jobID string, intent Intent, report stepReport) (ledger.Entry, error) {
	if currCheckErrorIntent := store.CheckCurrency(intent.FromAccountID, intent.CurrencyCode); currCheckErrorIntent != nil {
		return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepCurrency, Err: currCheckErrorIntent}
	}

	var receiverCurrency string
	if currCheckErrorReceiver := store.CheckCurrency(intent.ToAccountID, intent.CurrencyCode); currCheckErrorReceiver != nil {
		var mismatch *apperrors.CurrencyMismatchError
		if !errors.As(currCheckErrorReceiver, &mismatch) {
			return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepCurrency, Err: currCheckErrorReceiver}
		}
		receiverCurrency = mismatch.AccountCurrency
	}
	if receiverCurrency == "" {
		report(apperrors.PipelineStepCurrency, intent.CurrencyCode)
	} else {
		report(apperrors.PipelineStepCurrency, intent.CurrencyCode+" -> "+receiverCurrency+", will convert")
	}

	if err := kycChecker(store, intent); err != nil {
		return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepKYC, Err: err}
	}
	report(apperrors.PipelineStepKYC, "within limits")

	splitCut, splitErr := money.SplitHouseCut(intent.Amount)
	if splitErr != nil {
		return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepSplit, Err: splitErr}
	}

	if len(splitCut) != 2 {
		return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepSplit, Err: apperrors.ErrSplitShareCount}
	}
	report(apperrors.PipelineStepSplit, "house "+strconv.FormatInt(splitCut[0], 10)+", receiver "+strconv.FormatInt(splitCut[1], 10))

	if err := checkContext(ctx, jobID, apperrors.PipelineStepBuildEntry); err != nil {
		return ledger.Entry{}, err
	}

	var mainEntry ledger.Entry
	var buildErr error
	if receiverCurrency == "" {
		mainEntry, buildErr = buildDirectEntry(store, jobID, intent, splitCut)
	} else {
		convertedAmount, convertErr := money.UnitConverter(intent.CurrencyCode, receiverCurrency, splitCut[1])
		if convertErr != nil {
			return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepConvert, Err: convertErr}
		}
		report(apperrors.PipelineStepConvert, strconv.FormatInt(splitCut[1], 10)+" "+intent.CurrencyCode+" -> "+strconv.FormatInt(convertedAmount, 10)+" "+receiverCurrency)
		mainEntry, buildErr = buildCrossCurrencyEntry(store, jobID, intent, splitCut, receiverCurrency, convertedAmount)
	}
	return mainEntry, buildErr
}

func prepareBulk(ctx context.Context, store *ledger.AccountStore, jobID string, intent Intent, report stepReport) (ledger.Entry, []SkippedRecipient, error) {
	recipients := intent.Recipients
	if len(recipients) == 0 {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepIntent, Err: apperrors.ErrBulkTransferNoRecipients}
	}

	for _, recipient := range recipients {
		if err := checkContext(ctx, jobID, apperrors.PipelineStepIntent); err != nil {
			return ledger.Entry{}, nil, err
		}
		if currCheckError := store.CheckCurrency(recipient.AccountID, intent.CurrencyCode); currCheckError != nil {
			return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepCurrency, Err: currCheckError}
		}
	}

	if currCheckErrorIntent := store.CheckCurrency(intent.FromAccountID, intent.CurrencyCode); currCheckErrorIntent != nil {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepCurrency, Err: currCheckErrorIntent}
	}
	report(apperrors.PipelineStepCurrency, "all "+intent.CurrencyCode)

	if err := kycChecker(store, intent); err != nil {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepKYC, Err: err}
	}
	report(apperrors.PipelineStepKYC, "sender within limit")

	weights := make([]int64, len(recipients))
	for i, recipient := range recipients {
		weights[i] = recipient.Weight
	}
	shares, allocateErr := money.Allocate(intent.Amount, weights)
	if allocateErr != nil {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepSplit, Err: allocateErr}
	}
	report(apperrors.PipelineStepSplit, strconv.Itoa(len(shares))+" shares")

	passed, rejected, recipientErr := kycCheckRecipients(store, recipients, shares)
	if recipientErr != nil {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepKYC, Err: recipientErr}
	}
	if len(passed) == 0 {
		return ledger.Entry{}, nil, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepKYC, Err: apperrors.ErrNoRecipientPassedKYC}
	}

	skipped := make([]SkippedRecipient, len(rejected))
	for i, r := range rejected {
		skipped[i] = SkippedRecipient{Index: r.Index, AccountID: r.AccountID, Share: r.Share}
	}
	report(apperrors.PipelineStepKYC, "receivers: "+strconv.Itoa(len(passed))+" passed, "+strconv.Itoa(len(skipped))+" skipped")

	if err := checkContext(ctx, jobID, apperrors.PipelineStepBuildEntry); err != nil {
		return ledger.Entry{}, nil, err
	}

	entry, buildErr := buildBulkEntry(store, jobID, intent, shares, passed)
	if buildErr != nil {
		return ledger.Entry{}, nil, buildErr
	}
	return entry, skipped, nil
}
