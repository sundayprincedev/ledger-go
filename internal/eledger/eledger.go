package eledger

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/jobs"
)

type Category string
type Source string

const (
	CategoryWrite    Category = "write"
	CategoryCurrency Category = "currency"
	CategoryTransfer Category = "transfer"
	CategorySystem   Category = "system"
	CategoryCrash    Category = "crash"
	CategoryELedger  Category = "eledger"
)

const (
	SourceSystem   Source = "system"
	SourceELedger  Source = "eledger"
	SourceShutdown Source = "shutdown"
	SourceCrash    Source = "crash"
	SourceWrite    Source = "write"
	SourceCurrency Source = "currency"
	SourceTransfer Source = "transfer"
)

type ChainItem struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

type EledgerEntry struct {
	EntryID        uint64       `json:"entry_id"`
	JobID          string       `json:"job_id"`
	Source         Source       `json:"source"`
	Category       Category     `json:"category"`
	Timestamp      time.Time    `json:"timestamp"`
	Intent         *jobs.Intent `json:"intent,omitempty"`
	Note           string       `json:"note"`
	Chain          []ChainItem  `json:"chain"`
	ShutdownReason string       `json:"shutdown_reason,omitempty"`
}

type ELedgerWriter struct {
	mu        sync.Mutex
	file      *os.File
	nextID    uint64
	lastEntry *EledgerEntry
	tornTail  bool
}

func OpenELedgerWriter(path string) (*ELedgerWriter, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0644)
	if err != nil {
		return nil, &apperrors.ELedgerError{Step: apperrors.ELedgerStepOpen, Path: path, Err: err}
	}

	if err := syncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, &apperrors.ELedgerError{Step: apperrors.ELedgerStepSyncDir, Path: path, Err: err}
	}

	lastEntry, tornTail, err := recoverTail(f, path)
	if err != nil {
		f.Close()
		return nil, err
	}

	var lastID uint64
	if lastEntry != nil {
		lastID = lastEntry.EntryID
	}

	return &ELedgerWriter{file: f, nextID: lastID + 1, lastEntry: lastEntry, tornTail: tornTail}, nil
}

func (lw *ELedgerWriter) Write(entry EledgerEntry) error {
	lw.mu.Lock()
	defer lw.mu.Unlock()

	return lw.writeLocked(entry)
}

func (lw *ELedgerWriter) writeLocked(entry EledgerEntry) (err error) {
	if lw.file == nil {
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepWrite, Err: apperrors.ErrELedgerClosed}
	}

	defer func() {
		if r := recover(); r != nil {
			stack := make([]byte, 4096)
			stack = stack[:runtime.Stack(stack, false)]

			lw.file.Close()
			lw.file = nil

			err = &apperrors.ELedgerError{Step: apperrors.ELedgerStepPanic, Err: fmt.Errorf("%v", r), Stack: string(stack)}
		}
	}()

	entryID := lw.generateEntryID()

	entry.EntryID = entryID

	jsonData, err := json.Marshal(entry)
	if err != nil {
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepMarshal, Err: err}
	}

	if _, err := lw.file.Write(append(jsonData, '\n')); err != nil {
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepWrite, Err: err}
	}

	if err := lw.file.Sync(); err != nil {
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepSync, Err: err}
	}

	return nil
}

func (lw *ELedgerWriter) RecordStartup() error {
	switch {
	case lw.lastEntry == nil && !lw.tornTail:
		return lw.Write(EledgerEntry{
			Source:    SourceSystem,
			Category:  CategorySystem,
			Timestamp: time.Now(),
			Note:      "System startup, first run.",
		})

	case lw.lastEntry != nil && lw.lastEntry.Source == SourceShutdown:
		return lw.Write(EledgerEntry{
			Source:         SourceSystem,
			Category:       CategorySystem,
			Timestamp:      time.Now(),
			Note:           "System startup after clean shutdown.",
			ShutdownReason: lw.lastEntry.ShutdownReason,
		})

	default:
		return lw.Write(EledgerEntry{
			Source:    SourceCrash,
			Category:  CategoryCrash,
			Timestamp: time.Now(),
			Note:      "System startup after crash.",
			Chain:     parseErrChain(crashEvidence(lw.lastEntry, lw.tornTail)),
		})
	}
}

func (lw *ELedgerWriter) Shutdown(reason string) error {
	lw.mu.Lock()
	defer lw.mu.Unlock()

	writeErr := lw.writeLocked(EledgerEntry{
		JobID:          "system",
		Source:         SourceShutdown,
		Category:       CategorySystem,
		Timestamp:      time.Now(),
		Note:           "System shutdown.",
		ShutdownReason: reason,
	})
	closeErr := lw.closeLocked()

	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (lw *ELedgerWriter) Close() error {
	lw.mu.Lock()
	defer lw.mu.Unlock()

	return lw.closeLocked()
}

func (lw *ELedgerWriter) closeLocked() error {
	if lw.file == nil {
		return nil
	}

	file := lw.file
	lw.file = nil

	if err := file.Sync(); err != nil {
		file.Close()
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepSync, Err: err}
	}

	if err := file.Close(); err != nil {
		return &apperrors.ELedgerError{Step: apperrors.ELedgerStepClose, Err: err}
	}
	return nil
}
