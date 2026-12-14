package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/sundayprincedev/ledger/internal/data"
	"github.com/sundayprincedev/ledger/internal/eledger"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/faults"
	"github.com/sundayprincedev/ledger/internal/jobs"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

type serveConfig struct {
	addr         string
	dataDir      string
	seedSource   string
	uiDir        string
	pace         time.Duration
	slowDisk     time.Duration
	restartDelay time.Duration
	grace        time.Duration
	jobTimeout   time.Duration
}

type status string

const (
	statusStarting status = "starting"
	statusRunning  status = "running"
	statusStopping status = "stopping"
	statusStopped  status = "stopped"
	statusCrashed  status = "crashed"
	statusHalted   status = "halted"
)

type damage struct {
	record   int
	offset   int64
	original byte
}

type server struct {
	cfg      serveConfig
	hub      *hub
	out      *log.Logger
	switches *faults.Switches

	mu       sync.Mutex
	status   status
	inst     *instance
	epoch    uint64
	boots    int
	damaged  *damage
	lastSeed *data.SeedData
}

func newServer(cfg serveConfig) *server {
	h := newHub(os.Stdout)
	return &server{
		cfg:      cfg,
		hub:      h,
		out:      log.New(h, "", 0),
		switches: faults.NewSwitches(cfg.slowDisk),
		status:   statusStopped,
	}
}

func (s *server) seedPath() string    { return filepath.Join(s.cfg.dataDir, "seed.json") }
func (s *server) journalPath() string { return filepath.Join(s.cfg.dataDir, "ledger.log") }
func (s *server) eledgerPath() string { return filepath.Join(s.cfg.dataDir, "errors.jsonl") }

func serveMain(ctx context.Context, cfg serveConfig) int {
	s := newServer(cfg)
	if err := s.prepareDataDir(); err != nil {
		log.Println(err)
		return 1
	}

	s.boot()
	go s.publishStateLoop(ctx)

	srv := &http.Server{Addr: cfg.addr, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	listenErr := make(chan error, 1)
	go func() {
		s.out.Printf("server   listening on %s, data in %s", cfg.addr, cfg.dataDir)
		listenErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-listenErr:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Println(&apperrors.ServeError{Step: apperrors.ServeStepListen, Path: cfg.addr, Err: err})
			return 1
		}
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	if s.stop() == nil {
		s.waitWhileStopping()
	}
	return 0
}

func (s *server) boot() {
	s.mu.Lock()
	if s.status == statusStarting || s.status == statusRunning || s.status == statusStopping {
		s.mu.Unlock()
		return
	}
	s.status = statusStarting
	s.epoch++
	s.boots++
	boots := s.boots
	s.mu.Unlock()

	s.out.Printf("server   starting the ledger (boot %d)", boots)
	inst, err := s.startInstance()

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.status = statusHalted
		s.inst = nil
		return
	}
	s.inst = inst
	s.status = statusRunning
}

func (s *server) crash(reason string) error {
	s.mu.Lock()
	inst := s.inst
	if inst == nil || (s.status != statusRunning && s.status != statusStopping) {
		s.mu.Unlock()
		return apperrors.ErrServerDown
	}
	inst.killed.Store(true)
	s.inst = nil
	s.status = statusCrashed
	s.epoch++
	epoch := s.epoch
	s.mu.Unlock()

	s.out.Printf("killed   %s: no shutdown marker written, everything in memory is gone", reason)
	go inst.kill()

	time.AfterFunc(s.cfg.restartDelay, func() {
		s.mu.Lock()
		restart := s.epoch == epoch && s.status == statusCrashed
		s.mu.Unlock()
		if restart {
			s.boot()
		}
	})
	return nil
}

func (s *server) stop() error {
	s.mu.Lock()
	inst := s.inst
	if inst == nil || s.status != statusRunning {
		s.mu.Unlock()
		return apperrors.ErrServerDown
	}
	s.status = statusStopping
	s.mu.Unlock()

	s.out.Printf("signal   stop requested: finishing the job in flight, taking no new work")
	go s.finishStop(inst)
	return nil
}

func (s *server) finishStop(inst *instance) {
	inst.stopFeeding()

	reason := eledger.ShutdownSignal
	select {
	case <-inst.workerDone:
	case <-time.After(s.cfg.grace):
		inst.cancelWork()
		<-inst.workerDone
		reason = eledger.ShutdownGraceExpired
		inst.logger.Printf("grace period of %s expired: in-flight work was cancelled", s.cfg.grace)
	}
	inst.closeAll(reason)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inst == inst && !inst.killed.Load() {
		s.inst = nil
		s.status = statusStopped
	}
}

func (s *server) waitWhileStopping() {
	deadline := time.Now().Add(s.cfg.grace + 3*time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		st := s.status
		s.mu.Unlock()
		if st != statusStopping {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (s *server) restart() error {
	s.mu.Lock()
	st := s.status
	if st == statusStopped || st == statusCrashed || st == statusHalted {
		s.epoch++
	}
	s.mu.Unlock()

	switch st {
	case statusRunning:
		if err := s.stop(); err != nil {
			return err
		}
		go func() {
			s.waitWhileStopping()
			s.boot()
		}()
	case statusStopped, statusCrashed, statusHalted:
		go s.boot()
	default:
		return apperrors.ErrServerBusy
	}
	return nil
}

func (s *server) run() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inst == nil || s.status != statusRunning {
		return apperrors.ErrServerDown
	}
	return s.inst.enqueue()
}

func (s *server) toggleFault(name faults.Name) error {
	armed, err := s.switches.Toggle(name)
	if err != nil {
		return err
	}
	if armed {
		s.out.Printf("fault    %s armed", name)
	} else {
		s.out.Printf("fault    %s disarmed", name)
	}
	return nil
}

func (s *server) faultFired(name faults.Name) {
	switch name {
	case faults.SlowDisk:
		s.out.Printf("fault    slow_disk: this write stalls for %s", s.switches.Delay())
	default:
		s.out.Printf("fault    %s fired", name)
	}
}

func (s *server) wrongBalance(accountID string) error {
	s.mu.Lock()
	inst := s.inst
	running := s.status == statusRunning
	s.mu.Unlock()
	if inst == nil || !running {
		return apperrors.ErrServerDown
	}

	account, ok := inst.account(accountID)
	if !ok {
		return &apperrors.ServeError{Step: apperrors.ServeStepDecode, Path: accountID, Err: apperrors.ErrUnknownAccount}
	}

	delta := int64(12_345)
	if rand.IntN(2) == 0 {
		delta = -delta
	}
	before := inst.balances.Get(account.AccountID, account.CurrencyCode)
	inst.balances.Set(account.AccountID, account.CurrencyCode, before+delta)
	s.out.Printf("memory   %s %s %d -> %d: changed in memory only, the journal does not have it",
		account.AccountID, account.CurrencyCode, before, before+delta)
	return nil
}

func (s *server) rebuild() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.inst
	if inst == nil || s.status != statusRunning {
		return apperrors.ErrServerDown
	}
	if inst.active.Load() > 0 {
		return apperrors.ErrServerBusy
	}

	fresh := buildBalances(inst.seed.Accounts)
	replay, err := jobs.StartReadPipeline(context.Background(), s.journalPath(), ledger.NewIDRegistry(), fresh)
	if err != nil {
		s.out.Printf("rebuild  failed: %v", err)
		return &apperrors.ServeError{Step: apperrors.ServeStepRebuild, Path: s.journalPath(), Err: err}
	}

	corrected := 0
	for _, account := range inst.seed.Accounts {
		live := inst.balances.Get(account.AccountID, account.CurrencyCode)
		want := fresh.Get(account.AccountID, account.CurrencyCode)
		if live == want {
			continue
		}
		inst.balances.Set(account.AccountID, account.CurrencyCode, want)
		s.out.Printf("rebuild  %s %s %d -> %d", account.AccountID, account.CurrencyCode, live, want)
		corrected++
	}
	s.out.Printf("rebuild  replayed %d journal entries onto the opening balances: %d corrected", replay.Recovered, corrected)
	return nil
}

func (s *server) wipe() error {
	s.mu.Lock()
	if s.status == statusStarting || s.status == statusStopping {
		s.mu.Unlock()
		return apperrors.ErrServerBusy
	}
	inst := s.inst
	s.inst = nil
	s.status = statusStopped
	s.epoch++
	s.damaged = nil
	s.mu.Unlock()

	if inst != nil {
		inst.kill()
	}
	for _, path := range []string{s.journalPath(), s.eledgerPath()} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return &apperrors.ServeError{Step: apperrors.ServeStepWipe, Path: path, Err: err}
		}
	}
	s.out.Printf("wipe     ledger.log and errors.jsonl deleted")
	go s.boot()
	return nil
}

func (s *server) applySeed(seed data.SeedData) error {
	s.mu.Lock()
	st := s.status
	s.mu.Unlock()
	if st == statusStarting || st == statusStopping {
		return apperrors.ErrServerBusy
	}
	if err := writeSeed(s.seedPath(), seed); err != nil {
		return err
	}
	s.out.Printf("seed     seed.json saved: %d accounts, %d operations", len(seed.Accounts), len(seed.Operations))
	return s.restart()
}

func (s *server) rememberSeed(seed data.SeedData) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSeed = &seed
}

type accountView struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Currency string `json:"currency"`
	Name     string `json:"name,omitempty"`
	Tier     int    `json:"tier,omitempty"`
	Opening  int64  `json:"opening"`
	Balance  *int64 `json:"balance"`
}

type stateView struct {
	Status   status               `json:"status"`
	Busy     bool                 `json:"busy"`
	Boots    int                  `json:"boots"`
	Faults   map[faults.Name]bool `json:"faults"`
	Damaged  *int                 `json:"damaged"`
	Accounts []accountView        `json:"accounts"`
	Files    string               `json:"files"`
}

func (s *server) snapshot() stateView {
	s.mu.Lock()
	defer s.mu.Unlock()

	view := stateView{
		Status:   s.status,
		Boots:    s.boots,
		Faults:   s.switches.Armed(),
		Accounts: []accountView{},
		Files:    fileStamp(s.journalPath()) + "|" + fileStamp(s.eledgerPath()),
	}
	if s.damaged != nil {
		record := s.damaged.record + 1
		view.Damaged = &record
	}

	live := s.inst != nil && (s.status == statusRunning || s.status == statusStopping)
	if live {
		view.Busy = s.inst.active.Load() > 0
	}
	if s.lastSeed == nil {
		return view
	}
	for _, account := range s.lastSeed.Accounts {
		a := accountView{
			ID:       account.AccountID,
			Kind:     account.Kind,
			Currency: account.CurrencyCode,
			Name:     account.CustomerName,
			Tier:     account.Tier,
			Opening:  account.Balance,
		}
		if a.Name == "" {
			a.Name = account.MerchantName
		}
		if live {
			balance := s.inst.balances.Get(account.AccountID, account.CurrencyCode)
			a.Balance = &balance
		}
		view.Accounts = append(view.Accounts, a)
	}
	return view
}

func (s *server) publishStateLoop(ctx context.Context) {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		data, err := json.Marshal(s.snapshot())
		if err == nil {
			s.hub.publishState(data)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func fileStamp(path string) string {
	info, err := os.Stat(path)
	if err != nil {
		return "-"
	}
	return strconv.FormatInt(info.Size(), 10) + ":" + strconv.FormatInt(info.ModTime().UnixNano(), 10)
}
