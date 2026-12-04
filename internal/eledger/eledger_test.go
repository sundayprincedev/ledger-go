package eledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/jobs"
)

func tempLogPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "errors.jsonl")
}

func openWriter(t *testing.T, path string) *ELedgerWriter {
	t.Helper()
	w, err := OpenELedgerWriter(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return w
}

func readEntries(t *testing.T, path string) []EledgerEntry {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	var entries []EledgerEntry
	for _, line := range bytes.Split(data, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var entry EledgerEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("a written line must be valid JSON: %v\n%s", err, line)
		}
		entries = append(entries, entry)
	}
	return entries
}

func writeLines(t *testing.T, path string, lines ...string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(strings.Join(lines, "")), 0644); err != nil {
		t.Fatalf("preparing the log: %v", err)
	}
}

func TestOpenCreatesAMissingFileAndStartsAtOne(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)
	defer w.Close()

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("open must create the file: %v", err)
	}
	if w.nextID != 1 {
		t.Fatalf("an empty log starts at ID 1, got %d", w.nextID)
	}
	if w.lastEntry != nil || w.tornTail {
		t.Fatalf("an empty log has no last entry and no torn tail, got %+v torn=%v", w.lastEntry, w.tornTail)
	}
}

func TestOpenContinuesAfterTheLastEntryID(t *testing.T) {
	path := tempLogPath(t)
	writeLines(t, path,
		`{"entry_id":1,"source":"write_pipeline"}`+"\n",
		`{"entry_id":2,"source":"write_pipeline"}`+"\n",
		`{"entry_id":7,"source":"startup"}`+"\n",
	)

	w := openWriter(t, path)
	defer w.Close()

	if w.nextID != 8 {
		t.Fatalf("the next ID follows the last line's ID, expected 8, got %d", w.nextID)
	}
	if w.lastEntry == nil || w.lastEntry.EntryID != 7 || w.lastEntry.Source != "startup" {
		t.Fatalf("expected the last entry to be ID 7 from startup, got %+v", w.lastEntry)
	}
	if w.tornTail {
		t.Fatal("a log ending in a whole line has no torn tail")
	}
}

func TestOpenTruncatesATornLastLine(t *testing.T) {
	path := tempLogPath(t)
	good := `{"entry_id":1,"source":"write_pipeline"}` + "\n"
	writeLines(t, path, good, `{"entry_id":2,"sour`)

	w := openWriter(t, path)
	defer w.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	if string(data) != good {
		t.Fatalf("only the torn line must be removed, file is now:\n%q", data)
	}
	if w.nextID != 2 {
		t.Fatalf("the torn line's ID was never written, expected next ID 2, got %d", w.nextID)
	}
	if !w.tornTail {
		t.Fatal("open must report that it truncated a torn tail")
	}
	if w.lastEntry == nil || w.lastEntry.EntryID != 1 {
		t.Fatalf("the last entry is the last whole line, got %+v", w.lastEntry)
	}
}

func TestOpenRemembersAShutdownRecordAsTheLastEntry(t *testing.T) {
	path := tempLogPath(t)
	writeLines(t, path,
		`{"entry_id":1,"source":"system"}`+"\n",
		`{"entry_id":2,"source":"shutdown","shutdown_reason":"signal"}`+"\n",
	)

	w := openWriter(t, path)
	defer w.Close()

	if w.lastEntry == nil || w.lastEntry.Source != SourceShutdown || w.lastEntry.ShutdownReason != "signal" {
		t.Fatalf("expected the shutdown record with its reason, got %+v", w.lastEntry)
	}
}

func TestOpenRejectsACorruptCompleteLine(t *testing.T) {
	path := tempLogPath(t)
	writeLines(t, path,
		`{"entry_id":1}`+"\n",
		`not json at all`+"\n",
		`{"entry_id":3}`+"\n",
	)

	_, err := OpenELedgerWriter(path)

	var eledgerErr *apperrors.ELedgerError
	if !errors.As(err, &eledgerErr) || eledgerErr.Step != apperrors.ELedgerStepParse || eledgerErr.Line != 2 {
		t.Fatalf("expected a parse error at line 2, got %v", err)
	}

	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), `{"entry_id":3}`) {
		t.Fatal("a corrupt middle line must not cause the good lines after it to be removed")
	}
}

func TestOpenFailsWhenThePathCannotBeOpened(t *testing.T) {
	_, err := OpenELedgerWriter(t.TempDir())

	var eledgerErr *apperrors.ELedgerError
	if !errors.As(err, &eledgerErr) || eledgerErr.Step != apperrors.ELedgerStepOpen {
		t.Fatalf("expected an open error for a directory path, got %v", err)
	}
}

func TestWriteAppendsOneLinePerEntryWithSequentialIDs(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)

	intent := &jobs.Intent{Type: jobs.OpSingleTransfer, FromAccountID: "A", ToAccountID: "B", CurrencyCode: "USD", Amount: 5000}
	at := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

	for i := range 3 {
		entry := EledgerEntry{
			EntryID:   999,
			JobID:     fmt.Sprintf("job-%d", i),
			Source:    "write_pipeline",
			Category:  CategoryWrite,
			Timestamp: at,
			Intent:    intent,
		}
		if err := w.Write(entry); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	entries := readEntries(t, path)
	if len(entries) != 3 {
		t.Fatalf("expected 3 lines, got %d", len(entries))
	}
	for i, entry := range entries {
		if entry.EntryID != uint64(i+1) {
			t.Fatalf("the writer assigns IDs, expected %d, got %d", i+1, entry.EntryID)
		}
		if entry.JobID != fmt.Sprintf("job-%d", i) || entry.Category != CategoryWrite || !entry.Timestamp.Equal(at) {
			t.Fatalf("entry %d did not round-trip: %+v", i, entry)
		}
		if entry.Intent == nil || entry.Intent.FromAccountID != "A" || entry.Intent.Amount != 5000 {
			t.Fatalf("entry %d lost its intent: %+v", i, entry.Intent)
		}
	}
}

func TestWriteLeavesOutAMissingIntent(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)

	if err := w.Write(EledgerEntry{Source: "read_pipeline", Category: CategorySystem}); err != nil {
		t.Fatalf("write: %v", err)
	}
	w.Close()

	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), `"intent"`) {
		t.Fatalf("a record without an intent must not carry an intent key:\n%s", data)
	}
}

func TestWriteContinuesTheSequenceAcrossReopens(t *testing.T) {
	path := tempLogPath(t)

	first := openWriter(t, path)
	first.Write(EledgerEntry{Source: "startup", Category: CategoryCrash})
	first.Write(EledgerEntry{Source: "shutdown", Category: CategoryCrash})
	first.Close()

	second := openWriter(t, path)
	if err := second.Write(EledgerEntry{Source: "startup", Category: CategoryCrash}); err != nil {
		t.Fatalf("write after reopen: %v", err)
	}
	second.Close()

	entries := readEntries(t, path)
	if len(entries) != 3 || entries[2].EntryID != 3 {
		t.Fatalf("a reopened log must continue at 3, got %+v", entries)
	}
}

func TestConcurrentWritesGetUniqueIDs(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)

	const writers = 20
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Write(EledgerEntry{Source: "write_pipeline", Category: CategoryWrite}); err != nil {
				t.Errorf("write: %v", err)
			}
		}()
	}
	wg.Wait()
	w.Close()

	entries := readEntries(t, path)
	if len(entries) != writers {
		t.Fatalf("expected %d whole lines, got %d", writers, len(entries))
	}
	seen := make(map[uint64]bool)
	for _, entry := range entries {
		if seen[entry.EntryID] {
			t.Fatalf("ID %d was handed out twice", entry.EntryID)
		}
		seen[entry.EntryID] = true
	}
	for id := uint64(1); id <= writers; id++ {
		if !seen[id] {
			t.Fatalf("the sequence has a gap at %d", id)
		}
	}
}

func TestWriteOnAFailedFileReturnsAWriteError(t *testing.T) {
	w := openWriter(t, tempLogPath(t))
	w.file.Close()

	err := w.Write(EledgerEntry{Source: SourceWrite, Category: CategoryWrite})

	var eledgerErr *apperrors.ELedgerError
	if !errors.As(err, &eledgerErr) || eledgerErr.Step != apperrors.ELedgerStepWrite {
		t.Fatalf("expected a write-step error, got %v", err)
	}
}

func TestGenerateEntryIDHandsOutTheNextIDAndMovesOn(t *testing.T) {
	w := &ELedgerWriter{nextID: 5}

	if id := w.generateEntryID(); id != 5 {
		t.Fatalf("expected 5, got %d", id)
	}
	if id := w.generateEntryID(); id != 6 {
		t.Fatalf("expected 6, got %d", id)
	}
	if w.nextID != 7 {
		t.Fatalf("expected the counter at 7, got %d", w.nextID)
	}
}

type outerErr struct{ err error }

func (e *outerErr) Error() string { return "outer: " + e.err.Error() }
func (e *outerErr) Unwrap() error { return e.err }

func TestParseErrChainWalksEveryLayer(t *testing.T) {
	root := errors.New("disk full")
	err := &outerErr{err: fmt.Errorf("write: %w", root)}

	chain := parseErrChain(err)

	if len(chain) != 3 {
		t.Fatalf("expected 3 layers, got %d: %+v", len(chain), chain)
	}
	if chain[0].Type != "*eledger.outerErr" || chain[0].Message != "outer: write: disk full" {
		t.Fatalf("unexpected outer layer: %+v", chain[0])
	}
	if chain[1].Type != "*fmt.wrapError" || chain[1].Message != "write: disk full" {
		t.Fatalf("unexpected middle layer: %+v", chain[1])
	}
	if chain[2].Type != "*errors.errorString" || chain[2].Message != "disk full" {
		t.Fatalf("unexpected root layer: %+v", chain[2])
	}
}

func TestParseErrChainOfNilIsEmpty(t *testing.T) {
	if chain := parseErrChain(nil); len(chain) != 0 {
		t.Fatalf("a nil error has no chain, got %+v", chain)
	}
}

func TestDeriveCategoryFromTheStep(t *testing.T) {
	cause := errors.New("cause")
	jobErr := func(step apperrors.PipelineStep) error {
		return &apperrors.JobPipelineError{JobID: "job", Step: step, Err: cause}
	}

	tests := []struct {
		name string
		err  error
		want Category
	}{
		{"append is write", jobErr(apperrors.PipelineStepAppend), CategoryWrite},
		{"resolve is write", jobErr(apperrors.PipelineStepResolve), CategoryWrite},
		{"apply is write", jobErr(apperrors.PipelineStepApply), CategoryWrite},
		{"currency is currency", jobErr(apperrors.PipelineStepCurrency), CategoryCurrency},
		{"convert is currency", jobErr(apperrors.PipelineStepConvert), CategoryCurrency},
		{"kyc is transfer", jobErr(apperrors.PipelineStepKYC), CategoryTransfer},
		{"intent is transfer", jobErr(apperrors.PipelineStepIntent), CategoryTransfer},
		{"split is transfer", jobErr(apperrors.PipelineStepSplit), CategoryTransfer},
		{"unknown step is system", jobErr(apperrors.PipelineStep("new_step")), CategorySystem},
		{"wrapped job error is still found", apperrors.NewWorkerJobError("job", "job failed", jobErr(apperrors.PipelineStepKYC)), CategoryTransfer},
		{"no job error is system", errors.New("read pipeline broke"), CategorySystem},
		{"nil is system", nil, CategorySystem},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := deriveCategory(tt.err); got != tt.want {
				t.Fatalf("expected %s, got %s", tt.want, got)
			}
		})
	}
}

func lastEntryOf(t *testing.T, path string) EledgerEntry {
	t.Helper()
	entries := readEntries(t, path)
	if len(entries) == 0 {
		t.Fatal("expected at least one entry")
	}
	return entries[len(entries)-1]
}

func TestRecordStartupOnAnEmptyLogIsAFirstRun(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)

	if err := w.RecordStartup(); err != nil {
		t.Fatalf("record startup: %v", err)
	}
	w.Close()

	entry := lastEntryOf(t, path)
	if entry.EntryID != 1 || entry.Source != SourceSystem || entry.Category != CategorySystem || !strings.Contains(entry.Note, "first run") {
		t.Fatalf("expected a first-run startup record with ID 1, got %+v", entry)
	}
}

func TestRecordStartupAfterACleanShutdownCarriesTheReason(t *testing.T) {
	path := tempLogPath(t)

	first := openWriter(t, path)
	first.RecordStartup()
	if err := first.Shutdown("signal"); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	second := openWriter(t, path)
	if err := second.RecordStartup(); err != nil {
		t.Fatalf("record startup: %v", err)
	}
	second.Close()

	entry := lastEntryOf(t, path)
	if entry.Source != SourceSystem || !strings.Contains(entry.Note, "clean shutdown") || entry.ShutdownReason != "signal" {
		t.Fatalf("expected a clean-restart record carrying the reason, got %+v", entry)
	}
	if entry.EntryID != 3 {
		t.Fatalf("startup, shutdown, startup must be IDs 1-3 with no gap, got %d", entry.EntryID)
	}
}

func TestRecordStartupWithoutAShutdownRecordIsACrash(t *testing.T) {
	path := tempLogPath(t)

	first := openWriter(t, path)
	first.RecordStartup()
	first.Write(EledgerEntry{Source: SourceWrite, Category: CategoryWrite})
	first.Close()

	second := openWriter(t, path)
	if err := second.RecordStartup(); err != nil {
		t.Fatalf("record startup: %v", err)
	}
	second.Close()

	entry := lastEntryOf(t, path)
	if entry.Source != SourceCrash || entry.Category != CategoryCrash {
		t.Fatalf("expected a crash record, got %+v", entry)
	}
	if len(entry.Chain) != 1 || !strings.Contains(entry.Chain[0].Message, "last entry ID: 2") {
		t.Fatalf("the crash record must name the last entry, got %+v", entry.Chain)
	}
}

func TestRecordStartupReportsATornTailAsPartOfTheCrash(t *testing.T) {
	path := tempLogPath(t)
	writeLines(t, path,
		`{"entry_id":1,"source":"system"}`+"\n",
		`{"entry_id":2,"source":"shut`,
	)

	w := openWriter(t, path)
	if err := w.RecordStartup(); err != nil {
		t.Fatalf("record startup: %v", err)
	}
	w.Close()

	entry := lastEntryOf(t, path)
	if entry.Source != SourceCrash || entry.EntryID != 2 {
		t.Fatalf("expected a crash record reusing the torn line's ID 2, got %+v", entry)
	}
	if !strings.Contains(entry.Chain[0].Message, "torn tail truncated") {
		t.Fatalf("the crash record must mention the torn tail, got %+v", entry.Chain)
	}
}

func TestRecordStartupWhenTheOnlyRecordWasTornIsACrashNotAFirstRun(t *testing.T) {
	path := tempLogPath(t)
	writeLines(t, path, `{"entry_id":1,"sou`)

	w := openWriter(t, path)
	if err := w.RecordStartup(); err != nil {
		t.Fatalf("record startup: %v", err)
	}
	w.Close()

	entry := lastEntryOf(t, path)
	if entry.Source != SourceCrash || entry.EntryID != 1 {
		t.Fatalf("a log whose only line was torn is a crash, got %+v", entry)
	}
}

func TestShutdownWritesTheMarkerLastAndCloses(t *testing.T) {
	path := tempLogPath(t)
	w := openWriter(t, path)
	w.RecordStartup()

	if err := w.Shutdown("completed"); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	entry := lastEntryOf(t, path)
	if entry.Source != SourceShutdown || entry.ShutdownReason != "completed" {
		t.Fatalf("the last record must be the shutdown marker, got %+v", entry)
	}

	err := w.Write(EledgerEntry{Source: SourceWrite})
	if !errors.Is(err, apperrors.ErrELedgerClosed) {
		t.Fatalf("nothing may be written after the marker, got %v", err)
	}
	if len(readEntries(t, path)) != 2 {
		t.Fatal("a rejected write must not reach the file")
	}
}

func TestCloseTwiceIsSafe(t *testing.T) {
	w := openWriter(t, tempLogPath(t))

	if err := w.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("a second close must be a no-op, got %v", err)
	}
	if err := w.Shutdown("signal"); !errors.Is(err, apperrors.ErrELedgerClosed) {
		t.Fatalf("shutdown on a closed writer must report it is closed, got %v", err)
	}
}

func TestEntryFromFailureCarriesEverythingTheFailureKnows(t *testing.T) {
	intent := jobs.Intent{Type: jobs.OpSingleTransfer, FromAccountID: "A", ToAccountID: "B", CurrencyCode: "USD", Amount: 5000}
	pipelineErr := &apperrors.JobPipelineError{JobID: "job-1", Step: apperrors.PipelineStepKYC, Err: errors.New("limit exceeded")}
	failure := jobs.Failure{
		JobID:   "job-1",
		Payload: intent,
		Err:     apperrors.NewWorkerJobError("job-1", "job failed", pipelineErr),
	}

	entry := EntryFromFailure(failure)

	if entry.JobID != "job-1" || entry.Source != SourceWrite || entry.Category != CategoryTransfer {
		t.Fatalf("unexpected identity: %+v", entry)
	}
	if entry.Note != "job failed" {
		t.Fatalf("the note is the worker's reason, got %q", entry.Note)
	}
	if entry.Intent == nil || entry.Intent.FromAccountID != "A" || entry.Intent.Amount != 5000 {
		t.Fatalf("the intent must come from the payload, got %+v", entry.Intent)
	}
	if len(entry.Chain) != 3 || entry.Chain[0].Type != "*apperrors.WorkerJobError" || entry.Chain[2].Message != "limit exceeded" {
		t.Fatalf("the chain must hold every layer, got %+v", entry.Chain)
	}
	if entry.Timestamp.IsZero() {
		t.Fatal("the entry must be stamped")
	}
	if entry.EntryID != 0 {
		t.Fatal("the parser must leave the ID to the writer")
	}
}

func TestEntryFromFailureWithoutAnIntentPayload(t *testing.T) {
	failure := jobs.Failure{JobID: "job-2", Payload: "not an intent", Err: errors.New("transition broke")}

	entry := EntryFromFailure(failure)

	if entry.Intent != nil {
		t.Fatalf("a non-intent payload must leave the intent empty, got %+v", entry.Intent)
	}
	if entry.Category != CategorySystem || entry.Note != "transition broke" {
		t.Fatalf("a non-job error is system, noted by its message, got %+v", entry)
	}
}

func TestEntryFromSequenceKeepsTheNoteAndTheChain(t *testing.T) {
	cause := errors.New("record 4 is corrupt")
	err := &apperrors.ReadPipelineError{Step: apperrors.ReadStepDecode, Index: 4, Err: cause}

	entry := EntryFromSequence(err, "failed to start read pipeline")

	if entry.Source != SourceSystem || entry.Category != CategorySystem {
		t.Fatalf("a sequence failure is a system record, got %+v", entry)
	}
	if entry.Note != "failed to start read pipeline" {
		t.Fatalf("the note must be kept as given, got %q", entry.Note)
	}
	if len(entry.Chain) != 2 || entry.Chain[0].Type != "*apperrors.ReadPipelineError" || entry.Chain[1].Message != "record 4 is corrupt" {
		t.Fatalf("the chain must hold the pipeline error and its cause, got %+v", entry.Chain)
	}
	if entry.JobID != "" || entry.Intent != nil || entry.ShutdownReason != "" || entry.EntryID != 0 {
		t.Fatalf("a sequence entry carries no job, intent, reason or ID, got %+v", entry)
	}
	if entry.Timestamp.IsZero() {
		t.Fatal("the entry must be stamped")
	}
}
