package main

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sundayprincedev/ledger/internal/data"
	"github.com/sundayprincedev/ledger/internal/eledger"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/faults"
	"github.com/sundayprincedev/ledger/internal/jobs"
	"github.com/sundayprincedev/ledger/internal/journal"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

type gatedSink struct {
	inner  eledger.Sink
	killed *atomic.Bool
}

var _ eledger.Sink = (*gatedSink)(nil)

func (g *gatedSink) Write(entry eledger.EledgerEntry) error {
	if g.killed.Load() {
		return nil
	}
	return g.inner.Write(entry)
}

func (g *gatedSink) RecordStartup() error {
	if g.killed.Load() {
		return nil
	}
	return g.inner.RecordStartup()
}

func (g *gatedSink) Shutdown(reason string) error {
	if g.killed.Load() {
		return g.inner.Close()
	}
	return g.inner.Shutdown(reason)
}

func (g *gatedSink) Close() error {
	return g.inner.Close()
}

type batch struct {
	intents []jobs.Intent
	size    int
	sent    int
	got     int
	t       tally
}

type instance struct {
	killed atomic.Bool
	logger *log.Logger
	sink   *gatedSink

	seed     data.SeedData
	intents  []jobs.Intent
	balances *ledger.Balances
	file     *journal.FileJournal

	cancelWork context.CancelFunc
	jobCh      chan *jobs.Job
	errCh      chan jobs.Failure
	resultsCh  chan jobs.JobResult
	runs       chan *batch
	stopFeed   chan struct{}
	stopOnce   sync.Once
	workerDone chan struct{}
	collected  sync.WaitGroup
	closeOnce  sync.Once
	active     atomic.Int64

	batchMu sync.Mutex
	batches []*batch
}

func (s *server) startInstance() (*instance, error) {
	inst := &instance{}
	logger := log.New(gatedWriter{w: s.hub, killed: &inst.killed}, "", 0)
	inst.logger = logger

	writer, err := eledger.OpenELedgerWriter(s.eledgerPath())
	if err != nil {
		logger.Println(err)
		return nil, err
	}
	sink := &gatedSink{inner: writer, killed: &inst.killed}
	inst.sink = sink

	startupFailed := func(err error, note string) (*instance, error) {
		if note != "" {
			recordSequenceFailure(sink, logger, err, note)
		}
		if shutdownErr := sink.Shutdown(eledger.ShutdownStartupFailed); shutdownErr != nil {
			logger.Printf("shutting down the error ledger: %v", shutdownErr)
		}
		logger.Println(err)
		return nil, err
	}

	if err := sink.RecordStartup(); err != nil {
		return startupFailed(err, "")
	}

	seed, err := data.Load(s.seedPath())
	if err != nil {
		return startupFailed(err, "failed to load seed file")
	}
	s.rememberSeed(seed)

	store, err := buildStore(seed.Accounts)
	if err != nil {
		return startupFailed(err, "failed to build store")
	}

	intents, skipped := buildIntents(seed.Operations)
	logger.Printf("loaded %d accounts and %d operations: %d intents, skipped %s",
		len(seed.Accounts), len(seed.Operations), len(intents), describeSkipped(skipped))
	inst.seed = seed
	inst.intents = intents

	registry := ledger.NewIDRegistry()
	balances := buildBalances(seed.Accounts)
	inst.balances = balances

	s.noteTornTail()

	replay, err := jobs.StartReadPipeline(context.Background(), s.journalPath(), registry, balances)
	if err != nil {
		return startupFailed(err, "failed to start read pipeline")
	}
	logger.Printf("replayed %d journal entries: %d registered, %d duplicates",
		replay.Recovered, replay.Registered, len(replay.Duplicates))
	for _, duplicate := range replay.Duplicates {
		logger.Printf("warning  %v", duplicate)
	}

	inst.file = journal.Open(s.journalPath())
	target := faults.Wrap(inst.file, s.journalPath(), s.switches)
	target.Killed = inst.killed.Load
	target.OnTorn = func() { _ = s.crash("power cut halfway through a journal write") }
	target.OnFault = func(name faults.Name) { s.faultFired(name) }

	workCtx, cancelWork := context.WithCancel(context.Background())
	inst.cancelWork = cancelWork

	worker := jobs.NewWriteWorker(workCtx)
	worker.Tracer = stepPrinter{logger: logger, pace: s.cfg.pace}

	inst.jobCh = make(chan *jobs.Job)
	inst.errCh = make(chan jobs.Failure, 16)
	inst.resultsCh = make(chan jobs.JobResult, 16)
	inst.runs = make(chan *batch, 8)
	inst.stopFeed = make(chan struct{})
	inst.workerDone = make(chan struct{})

	worker.Start(1, inst.jobCh, inst.errCh, inst.resultsCh, worker.WriteWork(registry, store, balances, target))
	go func() {
		worker.Wg.Wait()
		close(inst.workerDone)
	}()

	inst.collect()
	go inst.feed(s.cfg.jobTimeout)

	return inst, nil
}

func (inst *instance) feed(timeout time.Duration) {
	defer close(inst.jobCh)
	defer inst.abandonQueued()

	for {
		select {
		case <-inst.stopFeed:
			return
		case b := <-inst.runs:
			for i, intent := range b.intents {
				select {
				case <-inst.stopFeed:
					inst.abandon(b, len(b.intents)-i)
					return
				case inst.jobCh <- jobs.NewWriteJob(intent, timeout):
					inst.batchMu.Lock()
					b.sent++
					inst.batchMu.Unlock()
				}
			}
		}
	}
}

func (inst *instance) abandonQueued() {
	for {
		select {
		case b := <-inst.runs:
			inst.abandon(b, len(b.intents))
		default:
			return
		}
	}
}

func (inst *instance) abandon(b *batch, unsent int) {
	inst.active.Add(-int64(unsent))
	inst.batchMu.Lock()
	defer inst.batchMu.Unlock()
	b.size -= unsent
	inst.settleLocked()
}

func (inst *instance) enqueue() error {
	b := &batch{intents: inst.intents, size: len(inst.intents)}
	inst.batchMu.Lock()
	inst.batches = append(inst.batches, b)
	inst.batchMu.Unlock()
	inst.active.Add(int64(b.size))

	select {
	case inst.runs <- b:
		return nil
	default:
		inst.active.Add(-int64(b.size))
		inst.batchMu.Lock()
		inst.batches = inst.batches[:len(inst.batches)-1]
		inst.batchMu.Unlock()
		return apperrors.ErrQueueFull
	}
}

func (inst *instance) collect() {
	inst.collected.Add(2)
	go func() {
		defer inst.collected.Done()
		for failure := range inst.errCh {
			inst.logger.Printf("error    %v", failure.Err)
			if err := inst.sink.Write(eledger.EntryFromFailure(failure)); err != nil {
				inst.logger.Printf("error ledger write failed: %v", err)
			}
		}
	}()
	go func() {
		defer inst.collected.Done()
		for result := range inst.resultsCh {
			inst.record(result)
		}
	}()
}

func (inst *instance) record(result jobs.JobResult) {
	inst.batchMu.Lock()
	defer inst.batchMu.Unlock()

	var t *tally
	if len(inst.batches) > 0 {
		t = &inst.batches[0].t
		inst.batches[0].got++
	} else {
		t = &tally{}
	}

	switch {
	case result.Success && result.Ack != nil && result.Ack.Status == jobs.AckAlreadyCompleted:
		t.alreadyDone++
		inst.logger.Printf("done     %s (already written, re-acked)", shortID(result.JobID))
	case result.Success:
		t.succeeded++
		inst.logger.Printf("ok       %s", shortID(result.JobID))
	case errors.Is(result.Err, apperrors.ErrOutcomeUnknown):
		t.outcomePending++
		inst.logger.Printf("pending  %s", shortID(result.JobID))
	default:
		t.failed++
		inst.logger.Printf("failed   %s", shortID(result.JobID))
	}

	inst.active.Add(-1)
	inst.settleLocked()
}

func (inst *instance) settleLocked() {
	for len(inst.batches) > 0 {
		b := inst.batches[0]
		if b.got < b.size {
			return
		}
		inst.batches = inst.batches[1:]
		if b.size > 0 {
			inst.summarize(b, b.size)
		}
	}
}

func (inst *instance) flushBatches() {
	inst.batchMu.Lock()
	defer inst.batchMu.Unlock()
	for _, b := range inst.batches {
		if b.sent > 0 {
			inst.summarize(b, b.sent)
		}
	}
	inst.batches = nil
}

func (inst *instance) summarize(b *batch, sent int) {
	for _, account := range inst.seed.Accounts {
		if now := inst.balances.Get(account.AccountID, account.CurrencyCode); now != account.Balance {
			inst.logger.Printf("balance  %s %s %d -> %d", account.AccountID, account.CurrencyCode, account.Balance, now)
		}
	}
	inst.logger.Printf("sent %d: %d ok, %d already done, %d failed, %d outcome pending",
		sent, b.t.succeeded, b.t.alreadyDone, b.t.failed, b.t.outcomePending)
}

func (inst *instance) stopFeeding() {
	inst.stopOnce.Do(func() { close(inst.stopFeed) })
}

func (inst *instance) closeAll(reason string) {
	inst.closeOnce.Do(func() {
		<-inst.workerDone
		close(inst.errCh)
		close(inst.resultsCh)
		inst.collected.Wait()
		inst.flushBatches()

		if err := inst.file.Close(); err != nil {
			inst.logger.Printf("closing the journal: %v", err)
		}
		if err := inst.sink.Shutdown(reason); err != nil {
			inst.logger.Printf("shutting down the error ledger: %v", err)
		}
		inst.cancelWork()
	})
}

func (inst *instance) kill() {
	inst.killed.Store(true)
	inst.stopFeeding()
	inst.cancelWork()
	inst.closeAll("")
}

func (inst *instance) account(accountID string) (data.SeedAccount, bool) {
	for _, account := range inst.seed.Accounts {
		if account.AccountID == accountID {
			return account, true
		}
	}
	return data.SeedAccount{}, false
}
