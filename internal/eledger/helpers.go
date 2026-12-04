package eledger

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
)

func recoverTail(f *os.File, path string) (*EledgerEntry, bool, error) {
	reader := bufio.NewReader(f)

	var offset int64
	var lastEntry *EledgerEntry
	lineNo := 0

	for {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			if len(line) == 0 {
				return lastEntry, false, nil
			}
			if err := truncateTail(f, offset); err != nil {
				return nil, false, &apperrors.ELedgerError{Step: apperrors.ELedgerStepTruncate, Path: path, Line: lineNo + 1, Err: err}
			}
			return lastEntry, true, nil
		}
		if err != nil {
			return nil, false, &apperrors.ELedgerError{Step: apperrors.ELedgerStepRead, Path: path, Line: lineNo + 1, Err: err}
		}

		lineNo++
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var entry EledgerEntry
			if err := json.Unmarshal(trimmed, &entry); err != nil {
				return nil, false, &apperrors.ELedgerError{Step: apperrors.ELedgerStepParse, Path: path, Line: lineNo, Err: err}
			}
			lastEntry = &entry
		}
		offset += int64(len(line))
	}
}

func truncateTail(f *os.File, offset int64) error {
	if err := f.Truncate(offset); err != nil {
		return err
	}
	return f.Sync()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func parseErrChain(e error) []ChainItem {
	var chain []ChainItem
	for e != nil {
		chain = append(chain, ChainItem{
			Type:    fmt.Sprintf("%T", e),
			Message: e.Error(),
		})
		e = errors.Unwrap(e)
	}
	return chain
}

var stepCategory = map[apperrors.PipelineStep]Category{
	apperrors.PipelineStepRegister:      CategoryWrite,
	apperrors.PipelineStepResolve:       CategoryWrite,
	apperrors.PipelineStepBuildEntry:    CategoryWrite,
	apperrors.PipelineStepValidateEntry: CategoryWrite,
	apperrors.PipelineStepMarshal:       CategoryWrite,
	apperrors.PipelineStepAppend:        CategoryWrite,
	apperrors.PipelineStepApply:         CategoryWrite,
	apperrors.PipelineStepComplete:      CategoryWrite,

	apperrors.PipelineStepCurrency: CategoryCurrency,
	apperrors.PipelineStepConvert:  CategoryCurrency,

	apperrors.PipelineStepIntent:   CategoryTransfer,
	apperrors.PipelineStepKYC:      CategoryTransfer,
	apperrors.PipelineStepSplit:    CategoryTransfer,
	apperrors.PipelineStepDispatch: CategoryTransfer,
}

func deriveCategory(e error) Category {
	var jobErr *apperrors.JobPipelineError
	if !errors.As(e, &jobErr) {
		return CategorySystem
	}
	if category, ok := stepCategory[jobErr.Step]; ok {
		return category
	}
	return CategorySystem
}

func (lw *ELedgerWriter) generateEntryID() uint64 {
	id := lw.nextID
	lw.nextID++
	return id
}

func crashEvidence(lastEntry *EledgerEntry, tornTail bool) error {
	switch {
	case lastEntry == nil:
		return errors.New("previous shutdown was not clean: the only record was torn and truncated")
	case tornTail:
		return fmt.Errorf("previous shutdown was not clean, last entry ID: %d, torn tail truncated", lastEntry.EntryID)
	default:
		return fmt.Errorf("previous shutdown was not clean, last entry ID: %d", lastEntry.EntryID)
	}
}
