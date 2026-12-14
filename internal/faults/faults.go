package faults

import (
	"os"
	"sync"
	"time"

	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/journal"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

type Name string

const (
	SlowDisk      Name = "slow_disk"
	FailNextWrite Name = "fail_next_write"
	FailNextSync  Name = "fail_next_sync"
	TornNextWrite Name = "torn_next_write"
)

var Names = []Name{SlowDisk, FailNextWrite, FailNextSync, TornNextWrite}

type Switches struct {
	mu    sync.Mutex
	armed map[Name]bool
	delay time.Duration
}

func NewSwitches(slowDiskDelay time.Duration) *Switches {
	return &Switches{armed: make(map[Name]bool), delay: slowDiskDelay}
}

func (s *Switches) Toggle(name Name) (bool, error) {
	if !known(name) {
		return false, &apperrors.ServeError{Step: apperrors.ServeStepDecode, Err: apperrors.ErrUnknownFault}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed[name] = !s.armed[name]
	return s.armed[name], nil
}

func (s *Switches) Armed() map[Name]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[Name]bool, len(Names))
	for _, name := range Names {
		out[name] = s.armed[name]
	}
	return out
}

func (s *Switches) Delay() time.Duration {
	return s.delay
}

func (s *Switches) on(name Name) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.armed[name]
}

func (s *Switches) take(name Name) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.armed[name] {
		return false
	}
	s.armed[name] = false
	return true
}

func known(name Name) bool {
	for _, n := range Names {
		if n == name {
			return true
		}
	}
	return false
}

type Journal struct {
	inner    ledger.Journal
	path     string
	switches *Switches

	Killed  func() bool
	OnTorn  func()
	OnFault func(name Name)
}

var _ ledger.Journal = (*Journal)(nil)

func Wrap(inner ledger.Journal, path string, switches *Switches) *Journal {
	return &Journal{inner: inner, path: path, switches: switches}
}

func (j *Journal) Append(payload []byte) error {
	if j.killed() {
		return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: apperrors.ErrProcessKilled}
	}

	if j.switches.on(SlowDisk) {
		j.fired(SlowDisk)
		time.Sleep(j.switches.Delay())
		if j.killed() {
			return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: apperrors.ErrProcessKilled}
		}
	}

	if j.switches.take(FailNextWrite) {
		j.fired(FailNextWrite)
		return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: apperrors.ErrInjectedFault}
	}

	if j.switches.take(TornNextWrite) {
		j.fired(TornNextWrite)
		if err := writeHalf(j.path, journal.EncodeFrame(payload, time.Now().UnixNano())); err != nil {
			return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: err}
		}
		if j.OnTorn != nil {
			j.OnTorn()
		}
		return &apperrors.WritePipelineError{Step: apperrors.StepWriteRecord, Err: apperrors.ErrProcessKilled}
	}

	if err := j.inner.Append(payload); err != nil {
		return err
	}

	if j.switches.take(FailNextSync) {
		j.fired(FailNextSync)
		return &apperrors.WritePipelineError{Step: apperrors.StepSyncRecord, Err: apperrors.ErrInjectedFault}
	}

	return nil
}

func (j *Journal) Recover() ([]journal.RawEntry, error) {
	if j.killed() {
		return nil, &apperrors.RecoveryPipelineError{Step: apperrors.RecoverStepOpenFile, Offset: -1, Err: apperrors.ErrProcessKilled}
	}
	return j.inner.Recover()
}

func (j *Journal) Close() error {
	return j.inner.Close()
}

func (j *Journal) Reset() {
	j.inner.Reset()
}

func (j *Journal) Poison() {
	j.inner.Poison()
}

func (j *Journal) killed() bool {
	return j.Killed != nil && j.Killed()
}

func (j *Journal) fired(name Name) {
	if j.OnFault != nil {
		j.OnFault(name)
	}
}

func writeHalf(path string, frame []byte) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(frame[:len(frame)/2]); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
