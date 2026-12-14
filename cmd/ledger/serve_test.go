package main

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sundayprincedev/ledger/internal/data"
	"github.com/sundayprincedev/ledger/internal/faults"
	"github.com/sundayprincedev/ledger/internal/jobs"
)

func testServer(t *testing.T) *server {
	t.Helper()

	s := newServer(serveConfig{
		dataDir:      t.TempDir(),
		seedSource:   seedFile,
		slowDisk:     50 * time.Millisecond,
		restartDelay: 50 * time.Millisecond,
		grace:        2 * time.Second,
		jobTimeout:   5 * time.Second,
	})
	s.hub.mirror = nil
	if err := s.prepareDataDir(); err != nil {
		t.Fatalf("preparing the data dir: %v", err)
	}
	s.boot()
	t.Cleanup(func() {
		if s.stop() == nil {
			s.waitWhileStopping()
		}
	})
	waitForStatus(t, s, statusRunning)
	return s
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s\n%s", what, terminal(nil))
}

func waitForStatus(t *testing.T, s *server, want status) {
	t.Helper()
	waitFor(t, "status "+string(want), func() bool { return s.snapshot().Status == want })
}

func terminal(s *server) string {
	if s == nil {
		return ""
	}
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	var b strings.Builder
	for _, line := range s.hub.backlog {
		b.WriteString(line.Text)
		b.WriteString("\n")
	}
	return b.String()
}

func waitForLine(t *testing.T, s *server, fragment string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(terminal(s), fragment) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("terminal never showed %q:\n%s", fragment, terminal(s))
}

func runAndWait(t *testing.T, s *server) {
	t.Helper()
	if err := s.run(); err != nil {
		t.Fatalf("run: %v", err)
	}
	waitFor(t, "the run to finish", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.inst != nil && s.inst.active.Load() == 0
	})
}

func balanceOf(t *testing.T, s *server, id string) (opening, now int64) {
	t.Helper()
	for _, account := range s.snapshot().Accounts {
		if account.ID == id {
			if account.Balance == nil {
				t.Fatalf("%s has no live balance", id)
			}
			return account.Opening, *account.Balance
		}
	}
	t.Fatalf("no account %s", id)
	return 0, 0
}

func readErrors(t *testing.T, s *server) string {
	t.Helper()
	raw, err := os.ReadFile(s.eledgerPath())
	if err != nil {
		t.Fatalf("reading errors.jsonl: %v", err)
	}
	return string(raw)
}

func TestServeRunsTheSeedAndPrintsStepsAndSummary(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)

	waitForLine(t, s, "sent 8: 6 ok, 0 already done, 2 failed, 0 outcome pending")
	out := terminal(s)
	for _, want := range []string{"job      ", "step     ", " append          ok    written and synced", " kyc             fail  "} {
		if !strings.Contains(out, want) {
			t.Fatalf("terminal is missing %q:\n%s", want, out)
		}
	}

	opening, now := balanceOf(t, s, "CUR-001")
	if now == opening {
		t.Fatal("CUR-001 should have moved after the run")
	}
}

func TestServeSecondRunIsReAcked(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)
	runAndWait(t, s)
	waitForLine(t, s, "sent 8: 0 ok, 6 already done, 2 failed, 0 outcome pending")
}

func TestServeCrashWritesNoMarkerAndTheRestartDetectsIt(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)

	if err := s.crash("test kill"); err != nil {
		t.Fatalf("crash: %v", err)
	}
	if got := s.snapshot().Status; got != statusCrashed {
		t.Fatalf("status right after a crash = %s, want crashed", got)
	}
	waitFor(t, "the automatic restart", func() bool {
		v := s.snapshot()
		return v.Status == statusRunning && v.Boots == 2
	})

	log := readErrors(t, s)
	if strings.Contains(log, `"source":"shutdown"`) {
		t.Fatalf("a crash must not leave a shutdown marker:\n%s", log)
	}
	if !strings.Contains(log, "previous shutdown was not clean") {
		t.Fatalf("the restart should record the crash:\n%s", log)
	}
	waitForLine(t, s, "replayed 6 journal entries: 6 registered, 0 duplicates")
}

func TestServeGracefulStopWritesTheSignalMarker(t *testing.T) {
	s := testServer(t)
	if err := s.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	waitForStatus(t, s, statusStopped)
	if !strings.Contains(readErrors(t, s), `"shutdown_reason":"signal"`) {
		t.Fatal("a graceful stop should write a signal shutdown marker")
	}
	if err := s.run(); err == nil {
		t.Fatal("a stopped server must refuse work")
	}
}

func TestServeTornWriteCrashesAndTheTailIsCutOff(t *testing.T) {
	s := testServer(t)
	if err := s.toggleFault(faults.TornNextWrite); err != nil {
		t.Fatal(err)
	}
	if err := s.run(); err != nil {
		t.Fatal(err)
	}

	waitForLine(t, s, "killed   power cut halfway through a journal write")
	waitForLine(t, s, "of an unfinished record (record 1); recovery will cut them off")
	waitFor(t, "the restart", func() bool {
		v := s.snapshot()
		return v.Status == statusRunning && v.Boots == 2
	})

	records, err := scanJournal(s.journalPath())
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("the torn record should be gone after recovery, found %d records", len(records))
	}
}

func TestServeFailNextSyncIsResolvedFromTheJournal(t *testing.T) {
	s := testServer(t)
	if err := s.toggleFault(faults.FailNextSync); err != nil {
		t.Fatal(err)
	}
	runAndWait(t, s)
	waitForLine(t, s, "outcome unknown, resolver found the entry in the journal")
	waitForLine(t, s, "sent 8: 6 ok, 0 already done, 2 failed, 0 outcome pending")
}

func TestServeFailNextWriteRefusesOneJob(t *testing.T) {
	s := testServer(t)
	if err := s.toggleFault(faults.FailNextWrite); err != nil {
		t.Fatal(err)
	}
	runAndWait(t, s)
	waitForLine(t, s, "sent 8: 5 ok, 0 already done, 3 failed, 0 outcome pending")
}

func TestServeWrongBalanceIsCorrectedByRebuild(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)
	_, before := balanceOf(t, s, "CUR-001")

	if err := s.wrongBalance("CUR-001"); err != nil {
		t.Fatalf("wrong balance: %v", err)
	}
	if _, drifted := balanceOf(t, s, "CUR-001"); drifted == before {
		t.Fatal("the balance should have changed in memory")
	}

	if err := s.rebuild(); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if _, after := balanceOf(t, s, "CUR-001"); after != before {
		t.Fatalf("rebuild gave %d, want the journal's %d", after, before)
	}
	waitForLine(t, s, "1 corrected")
}

func TestServeDamagedRecordHaltsStartupUntilRestored(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)

	if err := s.damage(); err != nil {
		t.Fatalf("damage: %v", err)
	}
	if err := s.restart(); err != nil {
		t.Fatalf("restart: %v", err)
	}
	waitForStatus(t, s, statusHalted)
	waitForLine(t, s, "corrupted record encountered in middle of file")
	if !strings.Contains(readErrors(t, s), `"shutdown_reason":"startup failed"`) {
		t.Fatal("a failed startup should leave a startup failed marker")
	}

	if err := s.restore(); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if err := s.restart(); err != nil {
		t.Fatalf("restart after restore: %v", err)
	}
	waitForStatus(t, s, statusRunning)
}

func TestServeWipeStartsAFirstRun(t *testing.T) {
	s := testServer(t)
	runAndWait(t, s)

	if err := s.wipe(); err != nil {
		t.Fatalf("wipe: %v", err)
	}
	waitFor(t, "the boot after the wipe", func() bool {
		v := s.snapshot()
		return v.Status == statusRunning && v.Boots == 2
	})
	if log := readErrors(t, s); !strings.Contains(log, "System startup, first run.") || strings.Count(log, "\n") != 1 {
		t.Fatalf("a wiped server starts a fresh error ledger:\n%s", log)
	}
}

func TestServeAppliesAnEditedSeedOnRestart(t *testing.T) {
	s := testServer(t)
	seed, err := data.Load(s.seedPath())
	if err != nil {
		t.Fatal(err)
	}
	seed.Accounts[0].Balance = 999_999

	if err := s.applySeed(seed); err != nil {
		t.Fatalf("apply seed: %v", err)
	}
	waitFor(t, "the restart with the new seed", func() bool {
		v := s.snapshot()
		return v.Status == statusRunning && v.Boots == 2
	})
	if opening, _ := balanceOf(t, s, seed.Accounts[0].AccountID); opening != 999_999 {
		t.Fatalf("opening balance = %d, want 999999", opening)
	}
}

func TestServeHTTPRoutes(t *testing.T) {
	s := testServer(t)
	api := httptest.NewServer(s.routes())
	defer api.Close()

	post := func(path string) int {
		resp, err := http.Post(api.URL+path, "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	cases := []struct {
		path string
		want int
	}{
		{"/api/faults/meteor_strike", http.StatusNotFound},
		{"/api/wrong-balance/NOPE-001", http.StatusNotFound},
		{"/api/restore", http.StatusConflict},
		{"/api/damage", http.StatusConflict},
		{"/api/faults/slow_disk", http.StatusNoContent},
	}
	for _, c := range cases {
		if got := post(c.path); got != c.want {
			t.Fatalf("POST %s = %d, want %d", c.path, got, c.want)
		}
	}

	resp, err := http.Get(api.URL + "/api/state")
	if err != nil {
		t.Fatal(err)
	}
	var view stateView
	if err := json.NewDecoder(resp.Body).Decode(&view); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !view.Faults[faults.SlowDisk] || view.Status != statusRunning || len(view.Accounts) == 0 {
		t.Fatalf("unexpected state: %+v", view)
	}

	req, _ := http.NewRequest(http.MethodPut, api.URL+"/api/seed", strings.NewReader("{not json"))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("PUT a broken seed = %d, want 400", resp.StatusCode)
	}
}

func TestStepPrinterLinesLineUpWithTheOtherTags(t *testing.T) {
	var out bytes.Buffer
	p := stepPrinter{logger: log.New(&out, "", 0)}

	intent := jobs.Intent{Type: jobs.OpSingleTransfer, FromAccountID: "CUR-001", ToAccountID: "CUR-004", CurrencyCode: "NGN", Amount: 60000}
	p.JobStarted("6a6b42378614", intent)
	p.StepDone("6a6b42378614", "kyc", "within limits")
	p.StepDone("6a6b42378614", "marshal", "")

	want := "job      6a6b4237 single_transfer CUR-001 -> CUR-004 60000 NGN\n" +
		"step     6a6b4237 kyc             ok    within limits\n" +
		"step     6a6b4237 marshal         ok\n"
	if out.String() != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
	}
}
