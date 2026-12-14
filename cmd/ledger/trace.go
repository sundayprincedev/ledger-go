package main

import (
	"log"
	"strconv"
	"strings"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/jobs"
)

type stepPrinter struct {
	logger *log.Logger
	pace   time.Duration
}

var _ jobs.Tracer = stepPrinter{}

func (p stepPrinter) JobStarted(jobID string, intent jobs.Intent) {
	p.logger.Printf("job      %s %s", shortID(jobID), describeIntent(intent))
	p.wait()
}

func (p stepPrinter) StepDone(jobID string, step apperrors.PipelineStep, note string) {
	p.logger.Print(strings.TrimRight("step     "+shortID(jobID)+" "+pad(string(step), 15)+" ok    "+note, " "))
	p.wait()
}

func (p stepPrinter) StepFailed(jobID string, step apperrors.PipelineStep, err error) {
	p.logger.Print("step     " + shortID(jobID) + " " + pad(string(step), 15) + " fail  " + err.Error())
}

func (p stepPrinter) wait() {
	if p.pace > 0 {
		time.Sleep(p.pace)
	}
}

func describeIntent(intent jobs.Intent) string {
	var b strings.Builder
	b.WriteString(string(intent.Type))
	b.WriteString(" ")
	b.WriteString(intent.FromAccountID)
	b.WriteString(" -> ")
	if intent.Type == jobs.OpBulkTransfer {
		b.WriteString(strconv.Itoa(len(intent.Recipients)))
		b.WriteString(" recipients")
	} else {
		b.WriteString(intent.ToAccountID)
	}
	b.WriteString(" ")
	b.WriteString(strconv.FormatInt(intent.Amount, 10))
	b.WriteString(" ")
	b.WriteString(intent.CurrencyCode)
	return b.String()
}

func pad(s string, width int) string {
	if len(s) >= width {
		return s
	}
	return s + strings.Repeat(" ", width-len(s))
}
