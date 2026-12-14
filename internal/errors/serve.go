package apperrors

import (
	"errors"
	"strings"
)

var (
	ErrInjectedFault = errors.New("fault injected by the operator")
	ErrProcessKilled = errors.New("process killed")
	ErrUnknownFault  = errors.New("unknown fault")

	ErrServerDown       = errors.New("the ledger is not running")
	ErrServerBusy       = errors.New("the ledger is still processing jobs")
	ErrQueueFull        = errors.New("too many runs are waiting")
	ErrUnknownAccount   = errors.New("unknown account")
	ErrNothingToDamage  = errors.New("the journal needs at least two whole records before one in the middle can be damaged")
	ErrAlreadyDamaged   = errors.New("a record is already damaged")
	ErrNothingToRestore = errors.New("no damaged record to restore")
)

type ServeStep string

const (
	ServeStepDataDir   ServeStep = "data_dir"
	ServeStepCopySeed  ServeStep = "copy_seed"
	ServeStepWriteSeed ServeStep = "write_seed"
	ServeStepDecode    ServeStep = "decode"
	ServeStepDamage    ServeStep = "damage"
	ServeStepRestore   ServeStep = "restore"
	ServeStepWipe      ServeStep = "wipe"
	ServeStepRebuild   ServeStep = "rebuild"
	ServeStepListen    ServeStep = "listen"
)

type ServeError struct {
	Step ServeStep
	Path string
	Err  error
}

func (e *ServeError) Error() string {
	var b strings.Builder
	b.WriteString("serve ")
	b.WriteString(string(e.Step))
	b.WriteString(" failed")
	if e.Path != "" {
		b.WriteString(" for ")
		b.WriteString(e.Path)
	}
	b.WriteString(": ")
	b.WriteString(e.Err.Error())
	return b.String()
}

func (e *ServeError) Unwrap() error {
	return e.Err
}
