package eledger

import (
	"errors"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/jobs"
)

func EntryFromFailure(failure jobs.Failure) EledgerEntry {
	entry := EledgerEntry{
		JobID:     failure.JobID,
		Source:    SourceWrite,
		Category:  deriveCategory(failure.Err),
		Timestamp: time.Now(),
		Note:      failureNote(failure.Err),
		Chain:     parseErrChain(failure.Err),
	}

	if intent, ok := failure.Payload.(jobs.Intent); ok {
		entry.Intent = &intent
	}

	return entry
}

func failureNote(err error) string {
	var workerErr *apperrors.WorkerJobError
	if errors.As(err, &workerErr) {
		return workerErr.Reason
	}
	if err == nil {
		return ""
	}
	return err.Error()
}

func EntryFromSequence(err error, note string) EledgerEntry {
	return EledgerEntry{
		Source:    SourceSystem,
		Category:  deriveCategory(err),
		Timestamp: time.Now(),
		Note:      note,
		Chain:     parseErrChain(err),
	}
}
