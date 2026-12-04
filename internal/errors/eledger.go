package apperrors

import (
	"errors"
	"fmt"
	"strings"
)

var ErrELedgerClosed = errors.New("eledger writer is closed")

type ELedgerStep string

const (
	ELedgerStepOpen     ELedgerStep = "open"
	ELedgerStepSyncDir  ELedgerStep = "sync_dir"
	ELedgerStepRead     ELedgerStep = "read"
	ELedgerStepParse    ELedgerStep = "parse"
	ELedgerStepTruncate ELedgerStep = "truncate"
	ELedgerStepMarshal  ELedgerStep = "marshal"
	ELedgerStepWrite    ELedgerStep = "write"
	ELedgerStepSync     ELedgerStep = "sync"
	ELedgerStepClose    ELedgerStep = "close"
	ELedgerStepPanic    ELedgerStep = "panic"
)

type ELedgerError struct {
	Step  ELedgerStep
	Path  string
	Line  int
	Err   error
	Stack string
}

func (e *ELedgerError) Error() string {
	var b strings.Builder
	b.WriteString("eledger ")
	b.WriteString(string(e.Step))
	b.WriteString(" failed")
	if e.Path != "" {
		b.WriteString(" for ")
		b.WriteString(e.Path)
	}
	if e.Line > 0 {
		b.WriteString(fmt.Sprintf(" at line %d", e.Line))
	}
	b.WriteString(": ")
	b.WriteString(e.Err.Error())
	return b.String()
}

func (e *ELedgerError) Unwrap() error {
	return e.Err
}
