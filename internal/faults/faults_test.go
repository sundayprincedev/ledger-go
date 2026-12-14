package faults

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/journal"
)

func testJournal(t *testing.T, delay time.Duration) (*Journal, *Switches, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.log")
	file := journal.Open(path)
	t.Cleanup(func() { _ = file.Close() })
	switches := NewSwitches(delay)
	return Wrap(file, path, switches), switches, path
}

func arm(t *testing.T, s *Switches, name Name) {
	t.Helper()
	armed, err := s.Toggle(name)
	if err != nil || !armed {
		t.Fatalf("arming %s: armed=%v err=%v", name, armed, err)
	}
}

func writeStep(t *testing.T, err error) apperrors.WritePipelineStep {
	t.Helper()
	var writeErr *apperrors.WritePipelineError
	if !errors.As(err, &writeErr) {
		t.Fatalf("want a WritePipelineError, got %T: %v", err, err)
	}
	return writeErr.Step
}

func recovered(t *testing.T, path string) []journal.RawEntry {
	t.Helper()
	entries, err := journal.RecoverAndClean(path)
	if err != nil {
		t.Fatalf("recovering: %v", err)
	}
	return entries
}

func TestUnarmedJournalPassesWritesThrough(t *testing.T) {
	j, _, path := testJournal(t, 0)
	if err := j.Append([]byte(`{"id":"a"}`)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if got := len(recovered(t, path)); got != 1 {
		t.Fatalf("recovered %d entries, want 1", got)
	}
}

func TestFailNextWriteFailsOnceAndWritesNothing(t *testing.T) {
	j, s, path := testJournal(t, 0)
	arm(t, s, FailNextWrite)

	err := j.Append([]byte(`{"id":"a"}`))
	if step := writeStep(t, err); step != apperrors.StepWriteRecord {
		t.Fatalf("step = %s, want write_record", step)
	}
	if !errors.Is(err, apperrors.ErrInjectedFault) {
		t.Fatalf("want ErrInjectedFault, got %v", err)
	}
	if got := len(recovered(t, path)); got != 0 {
		t.Fatalf("a failed write must leave nothing, recovered %d", got)
	}

	if err := j.Append([]byte(`{"id":"b"}`)); err != nil {
		t.Fatalf("the fault fires once, second append failed: %v", err)
	}
	if s.Armed()[FailNextWrite] {
		t.Fatal("the fault should disarm itself after firing")
	}
}

func TestFailNextSyncWritesTheRecordButReportsASyncFailure(t *testing.T) {
	j, s, path := testJournal(t, 0)
	arm(t, s, FailNextSync)

	err := j.Append([]byte(`{"id":"a"}`))
	if step := writeStep(t, err); step != apperrors.StepSyncRecord {
		t.Fatalf("step = %s, want sync_record", step)
	}
	if got := len(recovered(t, path)); got != 1 {
		t.Fatalf("the bytes should be on disk, recovered %d", got)
	}
}

func TestTornWriteLeavesHalfAFrameThatRecoveryCutsOff(t *testing.T) {
	j, s, path := testJournal(t, 0)
	if err := j.Append([]byte(`{"id":"whole"}`)); err != nil {
		t.Fatalf("first append: %v", err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	torn := false
	j.OnTorn = func() { torn = true }
	arm(t, s, TornNextWrite)

	payload := []byte(`{"id":"torn","lines":[]}`)
	err = j.Append(payload)
	if !errors.Is(err, apperrors.ErrProcessKilled) {
		t.Fatalf("a torn write should report the process as killed, got %v", err)
	}
	if !torn {
		t.Fatal("OnTorn should be called")
	}

	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantTail := int64(len(journal.EncodeFrame(payload, 0)) / 2)
	if got := after.Size() - before.Size(); got != wantTail {
		t.Fatalf("torn tail is %d bytes, want %d", got, wantTail)
	}

	entries := recovered(t, path)
	if len(entries) != 1 || string(entries[0].Payload) != `{"id":"whole"}` {
		t.Fatalf("recovery should keep only the whole record, got %d entries", len(entries))
	}
	if final, _ := os.Stat(path); final.Size() != before.Size() {
		t.Fatalf("recovery should truncate back to %d bytes, file is %d", before.Size(), final.Size())
	}
}

func TestKilledJournalRefusesToWriteOrRecover(t *testing.T) {
	j, _, path := testJournal(t, 0)
	j.Killed = func() bool { return true }

	if err := j.Append([]byte(`{"id":"a"}`)); !errors.Is(err, apperrors.ErrProcessKilled) {
		t.Fatalf("append after kill: want ErrProcessKilled, got %v", err)
	}
	if _, err := j.Recover(); !errors.Is(err, apperrors.ErrProcessKilled) {
		t.Fatalf("recover after kill: want ErrProcessKilled, got %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a killed journal must not create or touch the file")
	}
}

func TestSlowDiskDelaysEveryWriteUntilDisarmed(t *testing.T) {
	j, s, _ := testJournal(t, 40*time.Millisecond)
	fired := 0
	j.OnFault = func(name Name) {
		if name == SlowDisk {
			fired++
		}
	}
	arm(t, s, SlowDisk)

	start := time.Now()
	for range 2 {
		if err := j.Append([]byte(`{"id":"a"}`)); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("two slow writes took %s, want at least 80ms", elapsed)
	}
	if fired != 2 {
		t.Fatalf("slow disk fired %d times, want 2", fired)
	}
	if !s.Armed()[SlowDisk] {
		t.Fatal("slow disk stays armed until toggled off")
	}
}

func TestToggleRejectsAnUnknownFault(t *testing.T) {
	s := NewSwitches(0)
	if _, err := s.Toggle("meteor_strike"); !errors.Is(err, apperrors.ErrUnknownFault) {
		t.Fatalf("want ErrUnknownFault, got %v", err)
	}
}
