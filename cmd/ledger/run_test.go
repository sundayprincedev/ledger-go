package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sundayprincedev/ledger/internal/eledger"
	"github.com/sundayprincedev/ledger/internal/journal"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

func testConfig(t *testing.T) config {
	t.Helper()

	return config{
		seedPath:    seedFile,
		journalPath: filepath.Join(t.TempDir(), "ledger.log"),
		eledgerPath: filepath.Join(t.TempDir(), "errors.jsonl"),
		grace:       time.Second,
	}
}

func TestRunEndToEnd(t *testing.T) {
	cfg := testConfig(t)
	var out bytes.Buffer

	result, err := run(context.Background(), cfg, &out)
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if result.sent != 8 || result.tally.succeeded != 6 || result.tally.failed != 2 || result.tally.outcomePending != 0 {
		t.Fatalf("unexpected result: %+v\n%s", result, out.String())
	}
	if result.forced {
		t.Fatal("nothing should have needed the grace period")
	}

	log := out.String()
	for _, want := range []string{"transfer limit", "does not match"} {
		if !strings.Contains(log, want) {
			t.Fatalf("expected the output to mention %q:\n%s", want, log)
		}
	}

	file := journal.Open(cfg.journalPath)
	defer file.Close()

	records, err := file.Recover()
	if err != nil {
		t.Fatalf("recovering the journal: %v", err)
	}
	if len(records) != 6 {
		t.Fatalf("expected one journal record per successful job, got %d", len(records))
	}

	seen := make(map[string]bool)
	for _, record := range records {
		entry, err := ledger.EntryFromPayload(record.Payload, time.Unix(0, record.Timestamp))
		if err != nil {
			t.Fatalf("a journal record must decode and validate: %v", err)
		}
		if seen[entry.ID] {
			t.Fatalf("entry %s was written twice", entry.ID)
		}
		seen[entry.ID] = true
	}
}

func TestRunAbortsStartupWhenTheContextIsAlreadyCancelled(t *testing.T) {
	cfg := testConfig(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var out bytes.Buffer
	if _, err := run(ctx, cfg, &out); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected a cancellation error, got %v", err)
	}
	if _, err := os.Stat(cfg.journalPath); !os.IsNotExist(err) {
		t.Fatalf("nothing was appended, so the journal file should not exist (err: %v)", err)
	}
}

func TestRunReplaysTheJournalSoARerunWritesNothingTwice(t *testing.T) {
	cfg := testConfig(t)

	first, err := run(context.Background(), cfg, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if first.replay.Recovered != 0 || first.tally.succeeded != 6 {
		t.Fatalf("unexpected first run: %+v", first)
	}

	var out bytes.Buffer
	second, err := run(context.Background(), cfg, &out)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}

	if second.replay.Recovered != 6 || second.replay.Registered != 6 || len(second.replay.Duplicates) != 0 {
		t.Fatalf("the second run must replay the six written entries: %+v\n%s", second.replay, out.String())
	}
	if second.tally.succeeded != 0 || second.tally.alreadyDone != 6 || second.tally.failed != 2 {
		t.Fatalf("the six written jobs are re-acked, nothing is written twice: %+v\n%s", second.tally, out.String())
	}

	file := journal.Open(cfg.journalPath)
	defer file.Close()
	records, err := file.Recover()
	if err != nil {
		t.Fatalf("recovering the journal: %v", err)
	}
	if len(records) != 6 {
		t.Fatalf("the journal must still hold exactly six records, got %d", len(records))
	}
}

func TestRunReportsAMissingSeedFile(t *testing.T) {
	cfg := testConfig(t)
	cfg.seedPath = filepath.Join(t.TempDir(), "missing.json")

	if _, err := run(context.Background(), cfg, &bytes.Buffer{}); err == nil {
		t.Fatal("a missing seed file must fail the run")
	}
}

func TestDrainReturnsWithoutAnySignal(t *testing.T) {
	done := make(chan struct{})
	close(done)

	var cancelled atomic.Bool
	forced := drain(context.Background(), done, time.Second, func() { cancelled.Store(true) })

	if forced || cancelled.Load() {
		t.Fatal("work that finished on its own must not be cancelled")
	}
}

func TestDrainLetsWorkFinishInsideTheGracePeriod(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	var cancelled atomic.Bool
	result := make(chan bool, 1)
	go func() {
		result <- drain(ctx, done, 2*time.Second, func() { cancelled.Store(true) })
	}()

	cancel()
	time.Sleep(20 * time.Millisecond)
	close(done)

	if forced := <-result; forced || cancelled.Load() {
		t.Fatal("work that finishes inside the grace period must not be cancelled")
	}
}

func TestDrainCancelsWorkAfterTheGracePeriod(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	cancelled := make(chan struct{})

	result := make(chan bool, 1)
	go func() {
		result <- drain(ctx, done, 50*time.Millisecond, func() { close(cancelled) })
	}()

	cancel()

	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("work was not cancelled once the grace period expired")
	}
	close(done)

	if forced := <-result; !forced {
		t.Fatal("expected the drain to report that it had to force cancellation")
	}
}

func readELedger(t *testing.T, path string) []eledger.EledgerEntry {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening the error ledger: %v", err)
	}
	defer file.Close()

	var entries []eledger.EledgerEntry
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var entry eledger.EledgerEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			t.Fatalf("an error ledger line must be valid JSON: %v", err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestRunRecordsStartupAndACompletedShutdown(t *testing.T) {
	cfg := testConfig(t)

	if _, err := run(context.Background(), cfg, &bytes.Buffer{}); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if _, err := run(context.Background(), cfg, &bytes.Buffer{}); err != nil {
		t.Fatalf("second run: %v", err)
	}

	entries := readELedger(t, cfg.eledgerPath)
	if len(entries) != 8 {
		t.Fatalf("expected startup, 2 failures and shutdown per run, got %d entries: %+v", len(entries), entries)
	}

	if !strings.Contains(entries[0].Note, "first run") {
		t.Fatalf("the first record must be a first-run startup, got %+v", entries[0])
	}
	if entries[3].Source != eledger.SourceShutdown || entries[3].ShutdownReason != eledger.ShutdownCompleted {
		t.Fatalf("a run that finishes on its own must end with a completed marker, got %+v", entries[3])
	}
	if entries[4].Source == eledger.SourceCrash || entries[4].ShutdownReason != eledger.ShutdownCompleted {
		t.Fatalf("a rerun after a clean stop is a clean restart, got %+v", entries[4])
	}
	if entries[7].Source != eledger.SourceShutdown {
		t.Fatalf("the last record must be the shutdown marker, got %+v", entries[7])
	}
	for i, entry := range entries {
		if entry.EntryID != uint64(i+1) {
			t.Fatalf("IDs must run 1-8 with no gap, entry %d has %d", i, entry.EntryID)
		}
	}
}

func TestRunRecordsAStartupFailureAsTheShutdownReason(t *testing.T) {
	cfg := testConfig(t)
	cfg.seedPath = filepath.Join(t.TempDir(), "missing.json")

	if _, err := run(context.Background(), cfg, &bytes.Buffer{}); err == nil {
		t.Fatal("a missing seed file must fail the run")
	}

	entries := readELedger(t, cfg.eledgerPath)
	if len(entries) != 3 {
		t.Fatalf("expected startup, the failure and the shutdown marker, got %d: %+v", len(entries), entries)
	}

	failure := entries[1]
	if failure.Source != eledger.SourceSystem || failure.Category != eledger.CategorySystem || failure.Note != "failed to load seed file" {
		t.Fatalf("expected a system record for the seed failure, got %+v", failure)
	}
	if len(failure.Chain) == 0 || !strings.Contains(failure.Chain[len(failure.Chain)-1].Message, "no such file") {
		t.Fatalf("the failure must carry the error chain down to its cause, got %+v", failure.Chain)
	}
	if failure.ShutdownReason != "" || failure.JobID != "" || failure.Intent != nil {
		t.Fatalf("a sequence failure has no shutdown reason, job or intent, got %+v", failure)
	}

	last := entries[2]
	if last.Source != eledger.SourceShutdown || last.ShutdownReason != eledger.ShutdownStartupFailed {
		t.Fatalf("a failed startup must still close with a marker, got %+v", last)
	}
}

func TestRunWritesEveryFailedJobToTheErrorLedger(t *testing.T) {
	cfg := testConfig(t)

	if _, err := run(context.Background(), cfg, &bytes.Buffer{}); err != nil {
		t.Fatalf("run: %v", err)
	}

	var failures []eledger.EledgerEntry
	for _, entry := range readELedger(t, cfg.eledgerPath) {
		if entry.Source == eledger.SourceWrite {
			failures = append(failures, entry)
		}
	}
	if len(failures) != 2 {
		t.Fatalf("expected one record per failed job, got %d: %+v", len(failures), failures)
	}

	categories := make(map[eledger.Category]bool)
	for _, entry := range failures {
		if entry.JobID == "" || entry.Intent == nil || len(entry.Chain) == 0 || entry.Note == "" {
			t.Fatalf("a failure record needs its job, intent, chain and note: %+v", entry)
		}
		categories[entry.Category] = true
	}
	if !categories[eledger.CategoryTransfer] || !categories[eledger.CategoryCurrency] {
		t.Fatalf("expected one transfer and one currency failure, got %v", categories)
	}
}
